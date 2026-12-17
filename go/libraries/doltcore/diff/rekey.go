// Copyright 2026 Dolthub, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package diff

import (
	"context"
	"errors"
	"fmt"
	"io"

	"github.com/dolthub/dolt/go/libraries/doltcore/doltdb/durable"
	"github.com/dolthub/dolt/go/libraries/doltcore/schema"
	"github.com/dolthub/dolt/go/store/prolly"
	"github.com/dolthub/dolt/go/store/prolly/tree"
	"github.com/dolthub/dolt/go/store/val"
)

// ErrPrimaryKeySetChanged aliases [schema.ErrPrimaryKeySetChanged].
var ErrPrimaryKeySetChanged = schema.ErrPrimaryKeySetChanged

// UnmatchedFlags reports why rows could not be matched on a primary key change.
type UnmatchedFlags uint8

const (
	// UnmatchedKeyConflict reports NULL or colliding target key values.
	UnmatchedKeyConflict UnmatchedFlags = 1 << iota
	// UnmatchedDisjointKeys reports schemas that share no primary key column.
	UnmatchedDisjointKeys

	// UnmatchedNone reports that every row was matched cleanly.
	UnmatchedNone UnmatchedFlags = 0
)

// Has reports whether |f| includes |flag|.
func (f UnmatchedFlags) Has(flag UnmatchedFlags) bool {
	return f&flag != 0
}

var diffRekeyOpts = schema.RekeyOptions{
	MatchColumnNames:       true,
	IgnoreSecondaryIndexes: true,
}

// RekeyedIndexes holds two primary indexes aligned onto a common primary key,
// along with any rows that could not be matched. Callers should call
// [RekeyedIndexes.Close] when finished reading the rekeyed indexes so any
// temporary spill files are removed promptly.
type RekeyedIndexes struct {
	From, To                   durable.Index
	FromUnmatched, ToUnmatched durable.Index
	FromSch, ToSch             schema.Schema
	Unmatched                  UnmatchedFlags

	closers []io.Closer
}

var _ io.Closer = RekeyedIndexes{}

// Close releases temporary resources owned by any rekeyed indexes in |r|.
func (r RekeyedIndexes) Close() error {
	var errs []error
	for _, c := range r.closers {
		if c != nil {
			errs = append(errs, c.Close())
		}
	}
	return errors.Join(errs...)
}

// Equal reports whether both sides of |r| contain identical row data.
//
// Any unmatched row makes the sides unequal. Otherwise it compares the root
// hashes of [RekeyedIndexes.From] and [RekeyedIndexes.To], treating a nil
// index as empty.
func (r RekeyedIndexes) Equal() (bool, error) {
	if r.FromUnmatched != nil || r.ToUnmatched != nil {
		return false, nil
	}
	if r.From == nil && r.To == nil {
		return true, nil
	}
	if r.From == nil {
		return r.To.Empty()
	}
	if r.To == nil {
		return r.From.Empty()
	}
	fromHash, err := r.From.HashOf()
	if err != nil {
		return false, err
	}
	toHash, err := r.To.HashOf()
	if err != nil {
		return false, err
	}
	return fromHash.Equal(toHash), nil
}

// CheckRekeyable reports whether |fromSch| and |toSch| can be diffed without
// an unsupported primary key change error.
func CheckRekeyable(fromSch, toSch schema.Schema) error {
	if schema.ComparePrimaryKeys(fromSch, toSch) != schema.PrimaryKeysDiffer {
		return nil
	}
	if schema.IsKeyless(fromSch) || schema.IsKeyless(toSch) {
		return nil
	}
	_, _, _, err := schema.PlanCommonPrimaryKey(fromSch, toSch, diffRekeyOpts)
	return err
}

// RekeyPrimaryIndexes aligns |from| and |to| onto a common primary key via
// [schema.PlanCommonPrimaryKey], [rekeyMap], and [unmatchedPrimaryIndexes].
//
// Prolly diffs walk both primary indexes in primary-key order, so differing
// key layouts must be aligned before diffing. Callers should read matched rows
// using [RekeyedIndexes.FromSch] and [RekeyedIndexes.ToSch], and unmatched
// rows using the original schemas.
func RekeyPrimaryIndexes(ctx context.Context, from, to durable.Index, fromSch, toSch schema.Schema) (RekeyedIndexes, error) {
	if schema.ComparePrimaryKeys(fromSch, toSch) != schema.PrimaryKeysDiffer {
		return RekeyedIndexes{From: from, To: to, FromSch: fromSch, ToSch: toSch}, nil
	}
	if schema.IsKeyless(fromSch) || schema.IsKeyless(toSch) {
		return unmatchedPrimaryIndexes(from, to, fromSch, toSch)
	}

	fromPlan, toPlan, ok, err := schema.PlanCommonPrimaryKey(fromSch, toSch, diffRekeyOpts)
	if err != nil {
		return RekeyedIndexes{}, err
	}
	if !ok {
		return unmatchedPrimaryIndexes(from, to, fromSch, toSch)
	}

	res := RekeyedIndexes{From: from, To: to, FromSch: fromSch, ToSch: toSch}
	if fromPlan.Target() != nil {
		var closer io.Closer
		if res.From, res.FromUnmatched, closer, err = rekeyMap(ctx, from, fromPlan); err != nil {
			return RekeyedIndexes{}, err
		}
		res.closers = append(res.closers, closer)
		res.FromSch = fromPlan.Target()
	}
	if toPlan.Target() != nil {
		var closer io.Closer
		if res.To, res.ToUnmatched, closer, err = rekeyMap(ctx, to, toPlan); err != nil {
			_ = res.Close()
			return RekeyedIndexes{}, err
		}
		res.closers = append(res.closers, closer)
		res.ToSch = toPlan.Target()
	}
	if res.FromUnmatched != nil || res.ToUnmatched != nil {
		res.Unmatched = UnmatchedKeyConflict
	}
	return res, nil
}

// unmatchedPrimaryIndexes returns |from| and |to| directly as unmatched sides
// when their primary keys are disjoint or either schema is keyless, setting
// [UnmatchedDisjointKeys] if both sides contain rows.
func unmatchedPrimaryIndexes(from, to durable.Index, fromSch, toSch schema.Schema) (RekeyedIndexes, error) {
	fromEmpty, err := from.Empty()
	if err != nil {
		return RekeyedIndexes{}, err
	}
	toEmpty, err := to.Empty()
	if err != nil {
		return RekeyedIndexes{}, err
	}
	res := RekeyedIndexes{FromSch: fromSch, ToSch: toSch}
	if !fromEmpty {
		res.FromUnmatched = from
	}
	if !toEmpty {
		res.ToUnmatched = to
	}
	if !fromEmpty && !toEmpty {
		res.Unmatched = UnmatchedDisjointKeys
	}
	return res, nil
}

// rekeyMap partitions |idx| into a rekeyed index under |plan| and a non-empty
// unmatched index (nil when empty) for rows with NULL or duplicate target keys,
// delegating collision eviction to [unmatchCollision].
func rekeyMap(ctx context.Context, idx durable.Index, plan schema.RekeyPlan) (rekeyedIdx, unmatchedIdx durable.Index, closer io.Closer, err error) {
	srcMap, err := durable.ProllyMapFromIndex(idx)
	if err != nil {
		return nil, nil, nil, err
	}
	ns := tree.NewOverlayNodeStore(srcMap.NodeStore())
	defer func() {
		if err != nil {
			_ = ns.Close()
		}
	}()
	rrk, ok := durable.NewRowRekeyer(ns, plan)
	if !ok {
		return nil, nil, nil, fmt.Errorf("internal error: could not build row rekeyer for plan")
	}
	targetKD, targetVD := plan.Target().GetMapDescriptors(ns)
	srcKD, srcVD := srcMap.Descriptors()

	mutMap, err := prolly.NewEmptyMutableMap(ctx, ns, targetKD, targetVD)
	if err != nil {
		return nil, nil, nil, err
	}
	unmatchedMut, err := prolly.NewEmptyMutableMap(ctx, ns, srcKD, srcVD)
	if err != nil {
		return nil, nil, nil, err
	}
	var firstMut *prolly.MutableMap
	if !plan.PreservesUniqueness() {
		// firstMut uses targetKD's comparator so collated or normalized keys
		// (such as 'A' and 'a' under _ai_ci) match the same way mutMap does.
		firstMut, err = prolly.NewEmptyMutableMap(ctx, ns, targetKD, srcKD)
		if err != nil {
			return nil, nil, nil, err
		}
	}

	iter, err := srcMap.IterAll(ctx)
	if err != nil {
		return nil, nil, nil, err
	}
	// Check context cancellation periodically to amortize ctx.Err overhead.
	const cancelCheckInterval = 256
	for i := 0; ; i++ {
		if i%cancelCheckInterval == 0 && ctx.Err() != nil {
			return nil, nil, nil, ctx.Err()
		}
		srcKey, srcVal, err := iter.Next(ctx)
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return nil, nil, nil, err
		}
		targetKey, err := rrk.KeyTuple(ctx, srcKey, srcVal)
		if err != nil {
			return nil, nil, nil, err
		}
		// Check NULLs before probing firstMut so a non-nullable targetKD
		// comparator never sees a NULL field.
		unmatched := targetKD.HasNulls(targetKey)
		if !unmatched && firstMut != nil {
			if unmatched, err = unmatchCollision(ctx, srcMap, mutMap, unmatchedMut, firstMut, targetKey); err != nil {
				return nil, nil, nil, err
			}
		}
		if unmatched {
			if err = unmatchedMut.Put(ctx, srcKey, srcVal); err != nil {
				return nil, nil, nil, err
			}
			continue
		}
		targetVal, err := rrk.ValTuple(ctx, srcKey, srcVal)
		if err != nil {
			return nil, nil, nil, err
		}
		if firstMut != nil {
			if err = firstMut.Put(ctx, targetKey, srcKey); err != nil {
				return nil, nil, nil, err
			}
		}
		if err = mutMap.Put(ctx, targetKey, targetVal); err != nil {
			return nil, nil, nil, err
		}
	}

	rekeyed, err := mutMap.Map(ctx)
	if err != nil {
		return nil, nil, nil, err
	}
	unmatched, err := unmatchedMut.Map(ctx)
	if err != nil {
		return nil, nil, nil, err
	}
	if n, err := unmatched.Count(); err != nil {
		return nil, nil, nil, err
	} else if n > 0 {
		unmatchedIdx = durable.IndexFromProllyMap(unmatched)
	}
	return durable.IndexFromProllyMap(rekeyed), unmatchedIdx, ns, nil
}

// unmatchCollision reports whether |targetKey| has already been seen in
// |firstMut|. On the first collision it evicts the original row from |mutMap|
// into |unmatchedMut|, keeping the |firstMut| entry as a tombstone for
// subsequent duplicates.
func unmatchCollision(
	ctx context.Context,
	srcMap prolly.Map,
	mutMap, unmatchedMut, firstMut *prolly.MutableMap,
	targetKey val.Tuple,
) (bool, error) {
	var firstKey val.Tuple
	if err := firstMut.Get(ctx, targetKey, func(_, fk val.Tuple) error {
		firstKey = append(val.Tuple(nil), fk...)
		return nil
	}); err != nil || firstKey == nil {
		return false, err
	}
	if inMut, err := mutMap.Has(ctx, targetKey); err != nil || !inMut {
		return true, err
	}
	if err := mutMap.Delete(ctx, targetKey); err != nil {
		return true, err
	}
	return true, srcMap.Get(ctx, firstKey, func(fk, fv val.Tuple) error {
		if fk == nil {
			return nil
		}
		return unmatchedMut.Put(ctx, fk, fv)
	})
}
