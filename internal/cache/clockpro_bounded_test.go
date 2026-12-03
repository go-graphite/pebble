// Copyright 2026 The Pebble Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license that can be
// found in the LICENSE file.

package cache

import (
	"bytes"
	"fmt"
	"testing"

	"github.com/cockroachdb/pebble/internal/base"
	"github.com/stretchr/testify/require"
)

// A full shard with a single cold page and a long hot run. All blocks fit;
// neither oversized admissions nor a reservation are required for the storm.
func crowdedShard(t testing.TB, n int) (*Cache, *shard) {
	t.Helper()
	c := newShards(int64(n*32), 1)
	s := &c.shards[0]
	for i := 0; i < n; i++ {
		v := Alloc(32)
		copy(v.Buf(), bytes.Repeat([]byte{byte(i)}, 32))
		s.Set(1, base.FileNum(1).DiskFileNum(), uint64(i), v).Release()
	}
	for e := s.handCold; ; {
		e.ptype = etHot
		e.referenced.Store(false)
		e = e.next()
		if e == s.handCold {
			break
		}
	}
	s.handCold.prev().ptype = etCold
	s.sizeHot, s.countHot = int64((n-1)*32), int64(n-1)
	s.sizeCold, s.countCold = 32, 1
	s.coldTarget = 0
	return c, s
}

func TestColdHandBounded(t *testing.T) {
	for _, n := range []int{1024, 4096, 32768} {
		t.Run(fmt.Sprint(n), func(t *testing.T) {
			c, s := crowdedShard(t, n)
			start := s.handCold
			victim := start
			for i := 0; i < coldScanLimit; i++ {
				victim = victim.next()
			}
			held := s.Get(1, victim.key.fileNum, victim.key.offset)
			want := append([]byte(nil), held.Get()...)
			s.evict()
			// Exactly one value was reclaimed, without walking to the old cold page.
			require.Equal(t, victim.next(), s.handCold)
			require.Equal(t, etTest, victim.ptype)
			require.EqualValues(t, n*32-32, s.Size())
			require.EqualValues(t, 1, s.countTest)
			require.EqualValues(t, 1, s.countCold)
			require.EqualValues(t, n-2, s.countHot)
			s.checkConsistency()
			c.Unref()
			// Cache eviction/destruction cannot invalidate an outstanding handle.
			require.Equal(t, want, held.Get())
			held.Release()
		})
	}
}

func TestColdHandExpiresGhost(t *testing.T) {
	c, s := crowdedShard(t, 128)
	defer c.Unref()
	e := s.handCold
	e.setValue(nil)
	e.ptype = etTest
	s.sizeHot -= e.size
	s.countHot--
	s.sizeTest += e.size
	s.countTest++
	s.coldTarget = 17
	s.coldPasses = coldScanLimit
	next := e.next()
	s.runHandCold(s.countCold, s.sizeCold)
	require.Equal(t, next, s.handCold)
	require.Zero(t, s.sizeTest)
	require.Zero(t, s.countTest)
	require.Zero(t, s.coldTarget)
	s.checkConsistency()
}

func BenchmarkColdHandCrowded(b *testing.B) {
	for _, n := range []int{1024, 4096, 32768} {
		b.Run(fmt.Sprint(n), func(b *testing.B) {
			c, s := crowdedShard(b, n)
			defer c.Unref()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				// One insertion plus one eviction, with a twice-read new physical block.
				v := Alloc(32)
				s.Set(1, base.FileNum(1).DiskFileNum(), uint64(n+i), v).Release()
				h := s.Get(1, base.FileNum(1).DiskFileNum(), uint64(n+i))
				h.Release()
			}
		})
	}
}

func TestColdHandDoesNotEvictWithoutPressure(t *testing.T) {
	c, s := crowdedShard(t, 1024)
	defer c.Unref()
	s.maxSize += 32
	s.coldPasses = coldScanLimit
	s.runHandCold(s.countCold, s.sizeCold)
	require.EqualValues(t, 1024*32, s.Size())
	require.EqualValues(t, 1023, s.countHot)
	require.Zero(t, s.countTest)
	s.checkConsistency()
}
