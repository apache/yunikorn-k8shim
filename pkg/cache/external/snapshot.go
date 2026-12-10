/*
 Licensed to the Apache Software Foundation (ASF) under one
 or more contributor license agreements.  See the NOTICE file
 distributed with this work for additional information
 regarding copyright ownership.  The ASF licenses this file
 to you under the Apache License, Version 2.0 (the
 "License"); you may not use this file except in compliance
 with the License.  You may obtain a copy of the License at

     http://www.apache.org/licenses/LICENSE-2.0

 Unless required by applicable law or agreed to in writing, software
 distributed under the License is distributed on an "AS IS" BASIS,
 WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 See the License for the specific language governing permissions and
 limitations under the License.
*/

package external

import (
	fwk "k8s.io/kube-scheduler/framework"
	"k8s.io/kubernetes/pkg/scheduler/framework"
)

// nodeInfoListItem is an entry in the doubly-linked list of cached NodeInfos,
// ordered from most-recently-updated (head) to least-recently-updated (tail).
type nodeInfoListItem struct {
	info *framework.NodeInfo
	prev *nodeInfoListItem
	next *nodeInfoListItem
}

// CacheSnapshot is an immutable point-in-time snapshot of SchedulerCache state
// used by predicate plugins during PreFilter, Filter, and PreemptionFilter.
// Once published, a CacheSnapshot is never mutated, allowing arbitrary concurrent
// readers (including parallel preemption checks) to access it lock-free without
// data races.
type CacheSnapshot struct {
	generation             int64
	pvcGeneration          int64
	removedNodesGeneration int64

	nodesMap                                           map[string]*framework.NodeInfo
	nodesInfo                                          []fwk.NodeInfo
	nodesInfoPodsWithAffinity                          []fwk.NodeInfo
	nodesInfoPodsWithReqAntiAffinity                   []fwk.NodeInfo
	nodesInfoPodsWithRequiredNonHostScopedAntiAffinity []fwk.NodeInfo
	usedPVCs                                           map[string]struct{}
}

// Generation returns the cache generation represented by this snapshot.
func (s *CacheSnapshot) Generation() int64 {
	return s.generation
}

// GetNode returns the snapshotted NodeInfo for the given node name, or nil if not present.
func (s *CacheSnapshot) GetNode(name string) *framework.NodeInfo {
	return s.nodesMap[name]
}

// GetNodesInfo returns the snapshotted list of all nodes.
func (s *CacheSnapshot) GetNodesInfo() []fwk.NodeInfo {
	return s.nodesInfo
}

// GetNodesInfoPodsWithAffinity returns the snapshotted list of nodes containing pods with affinity.
func (s *CacheSnapshot) GetNodesInfoPodsWithAffinity() []fwk.NodeInfo {
	return s.nodesInfoPodsWithAffinity
}

// GetNodesInfoPodsWithReqAntiAffinity returns the snapshotted list of nodes containing pods with required anti-affinity.
func (s *CacheSnapshot) GetNodesInfoPodsWithReqAntiAffinity() []fwk.NodeInfo {
	return s.nodesInfoPodsWithReqAntiAffinity
}

// GetNodesInfoPodsWithRequiredNonHostScopedAntiAffinity returns the snapshotted list of nodes
// containing pods with required non-host-scoped anti-affinity.
func (s *CacheSnapshot) GetNodesInfoPodsWithRequiredNonHostScopedAntiAffinity() []fwk.NodeInfo {
	return s.nodesInfoPodsWithRequiredNonHostScopedAntiAffinity
}

// IsPVCUsedByPods reports whether the given PVC key ("namespace/name") is in use in this snapshot.
func (s *CacheSnapshot) IsPVCUsedByPods(key string) bool {
	_, ok := s.usedPVCs[key]
	return ok
}

// touchNode increments the cache generation, stamps the node's NodeInfo with the new
// generation, and moves it to the head of the doubly-linked list so UpdateSnapshot
// can incrementally clone only nodes modified since the previous snapshot.
// Must be called with cache.lock held for writing.
func (cache *SchedulerCache) touchNode(name string) {
	item, ok := cache.nodeItems[name]
	if !ok {
		return
	}
	cache.generation++
	item.info.Generation = cache.generation

	if item == cache.headNode {
		return
	}
	if item.prev != nil {
		item.prev.next = item.next
	}
	if item.next != nil {
		item.next.prev = item.prev
	}
	if cache.headNode != nil {
		cache.headNode.prev = item
	}
	item.next = cache.headNode
	item.prev = nil
	cache.headNode = item
}

// removeNodeFromList unlinks a node from the doubly-linked list and records the removal generation.
// Must be called with cache.lock held for writing.
func (cache *SchedulerCache) removeNodeFromList(name string) {
	item, ok := cache.nodeItems[name]
	if !ok {
		return
	}
	if item.prev != nil {
		item.prev.next = item.next
	}
	if item.next != nil {
		item.next.prev = item.prev
	}
	if item == cache.headNode {
		cache.headNode = item.next
	}
	item.prev = nil
	item.next = nil
	delete(cache.nodeItems, name)

	cache.generation++
	cache.removedNodesGeneration = cache.generation
}

// GetSnapshot returns the latest published immutable CacheSnapshot.
// If no snapshot has been published yet, it builds one via UpdateSnapshot.
func (cache *SchedulerCache) GetSnapshot() *CacheSnapshot {
	if snap := cache.snapshot.Load(); snap != nil {
		return snap
	}
	return cache.UpdateSnapshot()
}

type snapshotDelta struct {
	dirtyNodes                     map[string]*framework.NodeInfo
	nodeAdded                      bool
	nodesRemoved                   bool
	affinityListChanged            bool
	reqAntiAffinityListChanged     bool
	nonHostAntiAffinityListChanged bool
}

// UpdateSnapshot incrementally updates the published immutable CacheSnapshot to match
// the current SchedulerCache generation. Only NodeInfos whose Generation exceeds the
// previous snapshot's generation are cloned. If nothing has changed, the existing
// snapshot is returned with zero allocations.
func (cache *SchedulerCache) UpdateSnapshot() *CacheSnapshot {
	cache.snapshotMu.Lock()
	defer cache.snapshotMu.Unlock()

	cache.lock.RLock()
	defer cache.lock.RUnlock()

	prev := cache.snapshot.Load()
	if prev != nil && prev.generation == cache.generation {
		return prev
	}

	if prev == nil {
		snap := cache.buildFullSnapshotLocked()
		cache.snapshot.Store(snap)
		return snap
	}

	delta := cache.collectSnapshotDeltaLocked(prev)
	newNodesMap, newNodesInfo := cache.buildNodesMapAndListLocked(prev, delta)

	newAffinity := prev.nodesInfoPodsWithAffinity
	if delta.affinityListChanged {
		newAffinity = filterNodesInfo(newNodesMap, func(n *framework.NodeInfo) bool {
			return len(n.PodsWithAffinity) > 0
		})
	}

	newReqAntiAffinity := prev.nodesInfoPodsWithReqAntiAffinity
	if delta.reqAntiAffinityListChanged {
		newReqAntiAffinity = filterNodesInfo(newNodesMap, func(n *framework.NodeInfo) bool {
			return len(n.PodsWithRequiredAntiAffinity) > 0
		})
	}

	newNonHostAntiAffinity := prev.nodesInfoPodsWithRequiredNonHostScopedAntiAffinity
	if delta.nonHostAntiAffinityListChanged {
		newNonHostAntiAffinity = filterNodesInfo(newNodesMap, func(n *framework.NodeInfo) bool {
			return len(n.PodsWithRequiredNonHostScopedAntiAffinity) > 0
		})
	}

	newUsedPVCs := prev.usedPVCs
	if prev.pvcGeneration != cache.pvcGeneration {
		newUsedPVCs = make(map[string]struct{}, len(cache.pvcRefCounts))
		for k := range cache.pvcRefCounts {
			newUsedPVCs[k] = struct{}{}
		}
	}

	snap := &CacheSnapshot{
		generation:                       cache.generation,
		pvcGeneration:                    cache.pvcGeneration,
		removedNodesGeneration:           cache.removedNodesGeneration,
		nodesMap:                         newNodesMap,
		nodesInfo:                        newNodesInfo,
		nodesInfoPodsWithAffinity:        newAffinity,
		nodesInfoPodsWithReqAntiAffinity: newReqAntiAffinity,
		nodesInfoPodsWithRequiredNonHostScopedAntiAffinity: newNonHostAntiAffinity,
		usedPVCs: newUsedPVCs,
	}
	cache.snapshot.Store(snap)
	return snap
}

// collectSnapshotDeltaLocked walks from headNode (sorted by strictly decreasing Generation)
// and clones only nodes modified after prev.generation, while tracking affinity list changes.
// Must be called with cache.lock held for reading.
func (cache *SchedulerCache) collectSnapshotDeltaLocked(prev *CacheSnapshot) snapshotDelta {
	delta := snapshotDelta{
		dirtyNodes:   make(map[string]*framework.NodeInfo),
		nodesRemoved: prev.removedNodesGeneration != cache.removedNodesGeneration,
	}

	for item := cache.headNode; item != nil; item = item.next {
		if item.info.Generation <= prev.generation {
			break
		}
		np := item.info.Node()
		if np == nil {
			continue
		}
		clone := item.info.SnapshotConcrete()
		delta.dirtyNodes[np.Name] = clone

		existing, existed := prev.nodesMap[np.Name]
		if !existed {
			delta.nodeAdded = true
			delta.markAffinityChanges(nil, clone)
		} else {
			delta.markAffinityChanges(existing, clone)
		}
	}

	if delta.nodesRemoved {
		for name, existing := range prev.nodesMap {
			if _, stillExists := cache.nodesMap[name]; !stillExists {
				delta.markAffinityChanges(existing, nil)
			}
		}
	}

	return delta
}

func (d *snapshotDelta) markAffinityChanges(existing, updated *framework.NodeInfo) {
	if (existing != nil && len(existing.PodsWithAffinity) > 0) ||
		(updated != nil && len(updated.PodsWithAffinity) > 0) {
		d.affinityListChanged = true
	}
	if (existing != nil && len(existing.PodsWithRequiredAntiAffinity) > 0) ||
		(updated != nil && len(updated.PodsWithRequiredAntiAffinity) > 0) {
		d.reqAntiAffinityListChanged = true
	}
	if (existing != nil && len(existing.PodsWithRequiredNonHostScopedAntiAffinity) > 0) ||
		(updated != nil && len(updated.PodsWithRequiredNonHostScopedAntiAffinity) > 0) {
		d.nonHostAntiAffinityListChanged = true
	}
}

func (cache *SchedulerCache) buildNodesMapAndListLocked(prev *CacheSnapshot, delta snapshotDelta) (map[string]*framework.NodeInfo, []fwk.NodeInfo) {
	if len(delta.dirtyNodes) == 0 && !delta.nodesRemoved {
		return prev.nodesMap, prev.nodesInfo
	}

	newNodesMap := make(map[string]*framework.NodeInfo, len(cache.nodesMap))
	for name, existing := range prev.nodesMap {
		if delta.nodesRemoved {
			if _, stillExists := cache.nodesMap[name]; !stillExists {
				continue
			}
		}
		if updated, isDirty := delta.dirtyNodes[name]; isDirty {
			newNodesMap[name] = updated
		} else {
			newNodesMap[name] = existing
		}
	}
	if delta.nodeAdded {
		for name, added := range delta.dirtyNodes {
			newNodesMap[name] = added
		}
	}

	newNodesInfo := make([]fwk.NodeInfo, 0, len(newNodesMap))
	for _, n := range newNodesMap {
		newNodesInfo = append(newNodesInfo, n)
	}
	return newNodesMap, newNodesInfo
}

func filterNodesInfo(nodesMap map[string]*framework.NodeInfo, match func(*framework.NodeInfo) bool) []fwk.NodeInfo {
	result := make([]fwk.NodeInfo, 0)
	for _, n := range nodesMap {
		if match(n) {
			result = append(result, n)
		}
	}
	return result
}

// buildFullSnapshotLocked constructs a fresh CacheSnapshot from the entire cache.
// Must be called with cache.lock held for reading.
func (cache *SchedulerCache) buildFullSnapshotLocked() *CacheSnapshot {
	nodesMap := make(map[string]*framework.NodeInfo, len(cache.nodesMap))
	nodesInfo := make([]fwk.NodeInfo, 0, len(cache.nodesMap))
	affinity := make([]fwk.NodeInfo, 0)
	reqAntiAffinity := make([]fwk.NodeInfo, 0)
	nonHostAntiAffinity := make([]fwk.NodeInfo, 0)

	for name, nodeInfo := range cache.nodesMap {
		if nodeInfo.Node() == nil {
			continue
		}
		clone := nodeInfo.SnapshotConcrete()
		nodesMap[name] = clone
		nodesInfo = append(nodesInfo, clone)
		if len(clone.PodsWithAffinity) > 0 {
			affinity = append(affinity, clone)
		}
		if len(clone.PodsWithRequiredAntiAffinity) > 0 {
			reqAntiAffinity = append(reqAntiAffinity, clone)
		}
		if len(clone.PodsWithRequiredNonHostScopedAntiAffinity) > 0 {
			nonHostAntiAffinity = append(nonHostAntiAffinity, clone)
		}
	}

	usedPVCs := make(map[string]struct{}, len(cache.pvcRefCounts))
	for k := range cache.pvcRefCounts {
		usedPVCs[k] = struct{}{}
	}

	return &CacheSnapshot{
		generation:                       cache.generation,
		pvcGeneration:                    cache.pvcGeneration,
		removedNodesGeneration:           cache.removedNodesGeneration,
		nodesMap:                         nodesMap,
		nodesInfo:                        nodesInfo,
		nodesInfoPodsWithAffinity:        affinity,
		nodesInfoPodsWithReqAntiAffinity: reqAntiAffinity,
		nodesInfoPodsWithRequiredNonHostScopedAntiAffinity: nonHostAntiAffinity,
		usedPVCs: usedPVCs,
	}
}
