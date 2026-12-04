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
	"fmt"
	"testing"

	"gotest.tools/v3/assert"
	v1 "k8s.io/api/core/v1"
	apis "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/kubernetes/pkg/scheduler/framework"

	"github.com/apache/yunikorn-k8shim/pkg/client"
)

func makeTestNode(name string) *v1.Node {
	return &v1.Node{
		ObjectMeta: apis.ObjectMeta{
			Name: name,
			UID:  types.UID("uid-" + name),
		},
	}
}

func makeTestPod(name, nodeName string, pvcName string) *v1.Pod {
	p := &v1.Pod{
		ObjectMeta: apis.ObjectMeta{
			Name:      name,
			Namespace: "default",
			UID:       types.UID("uid-" + name),
		},
		Spec: v1.PodSpec{
			NodeName: nodeName,
		},
	}
	if pvcName != "" {
		p.Spec.Volumes = []v1.Volume{
			{
				Name: "vol",
				VolumeSource: v1.VolumeSource{
					PersistentVolumeClaim: &v1.PersistentVolumeClaimVolumeSource{
						ClaimName: pvcName,
					},
				},
			},
		}
	}
	return p
}

func TestUpdateSnapshotIncrementalAndImmutable(t *testing.T) {
	cache := NewSchedulerCache(client.NewMockedAPIProvider(false).GetAPIs())
	n1 := makeTestNode("node-1")
	n2 := makeTestNode("node-2")
	n3 := makeTestNode("node-3")
	cache.UpdateNode(n1)
	cache.UpdateNode(n2)
	cache.UpdateNode(n3)

	snap1 := cache.UpdateSnapshot()
	assert.Equal(t, 3, len(snap1.GetNodesInfo()))

	// Fast path: no mutations -> returns identical snapshot pointer.
	snapSame := cache.UpdateSnapshot()
	assert.Assert(t, snap1 == snapSame, "UpdateSnapshot with no changes should return identical snapshot")

	// Mutate only node-1 by assigning a pod with a PVC.
	pod1 := makeTestPod("pod-1", "node-1", "pvc-1")
	cache.UpdatePod(pod1)

	// snap1 must remain completely untouched (immutability).
	assert.Equal(t, 0, len(snap1.GetNode("node-1").GetPods()))
	assert.Assert(t, !snap1.IsPVCUsedByPods("default/pvc-1"))

	// Incremental UpdateSnapshot should clone ONLY node-1 and reuse node-2 and node-3 pointers.
	snap2 := cache.UpdateSnapshot()
	assert.Assert(t, snap2 != snap1)
	assert.Assert(t, snap2.Generation() > snap1.Generation())
	assert.Equal(t, 1, len(snap2.GetNode("node-1").GetPods()))
	assert.Assert(t, snap2.GetNode("node-1") != snap1.GetNode("node-1"), "dirty node must be cloned")
	assert.Assert(t, snap2.GetNode("node-2") == snap1.GetNode("node-2"), "clean node-2 must be reused")
	assert.Assert(t, snap2.GetNode("node-3") == snap1.GetNode("node-3"), "clean node-3 must be reused")
	assert.Assert(t, snap2.IsPVCUsedByPods("default/pvc-1"))

	// Remove node-3 and verify snapshot drops it while reusing clean node-2.
	cache.RemoveNode(n3)
	snap3 := cache.UpdateSnapshot()
	assert.Equal(t, 2, len(snap3.GetNodesInfo()))
	assert.Assert(t, snap3.GetNode("node-3") == nil)
	assert.Assert(t, snap3.GetNode("node-2") == snap2.GetNode("node-2"), "clean node-2 must still be reused")

	// Re-add node-3 and verify it reappears.
	cache.UpdateNode(n3)
	snap4 := cache.UpdateSnapshot()
	assert.Equal(t, 3, len(snap4.GetNodesInfo()))
	assert.Assert(t, snap4.GetNode("node-3") != nil)
}

func TestStoreCycleStateRejectsMissingPod(t *testing.T) {
	cache := NewSchedulerCache(client.NewMockedAPIProvider(false).GetAPIs())
	pod := makeTestPod("ghost-pod", "", "")

	stored := cache.StoreCycleState(pod, framework.NewCycleState())
	assert.Assert(t, !stored, "StoreCycleState must return false when pod is not in cache")
	assert.Assert(t, cache.GetCycleState(pod) == nil, "no orphaned CycleState should exist")

	cache.UpdatePod(pod)
	stored = cache.StoreCycleState(pod, framework.NewCycleState())
	assert.Assert(t, stored, "StoreCycleState must succeed when pod is in cache")
	assert.Assert(t, cache.GetCycleState(pod) != nil)
}

func setupBenchCache(numNodes int) *SchedulerCache {
	cache := NewSchedulerCache(client.NewMockedAPIProvider(false).GetAPIs())
	for i := 0; i < numNodes; i++ {
		node := makeTestNode(fmt.Sprintf("node-%d", i))
		cache.UpdateNode(node)
		// Put 5 pods on each node to reflect realistic NodeInfo size
		for j := 0; j < 5; j++ {
			pod := makeTestPod(fmt.Sprintf("pod-%d-%d", i, j), node.Name, "")
			cache.UpdatePod(pod)
		}
	}
	cache.UpdateSnapshot()
	return cache
}

func BenchmarkUpdateSnapshot_NoChanges_1000Nodes(b *testing.B) {
	cache := setupBenchCache(1000)
	b.ResetTimer()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		_ = cache.UpdateSnapshot()
	}
}

func BenchmarkUpdateSnapshot_1DirtyNode_1000Nodes(b *testing.B) {
	cache := setupBenchCache(1000)
	node0 := makeTestNode("node-0")
	b.ResetTimer()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		cache.UpdateNode(node0)
		_ = cache.UpdateSnapshot()
	}
}

func BenchmarkUpdateSnapshot_10DirtyNodes_1000Nodes(b *testing.B) {
	cache := setupBenchCache(1000)
	dirty := make([]*v1.Node, 10)
	for j := 0; j < 10; j++ {
		dirty[j] = makeTestNode(fmt.Sprintf("node-%d", j))
	}
	b.ResetTimer()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		for j := 0; j < 10; j++ {
			cache.UpdateNode(dirty[j])
		}
		_ = cache.UpdateSnapshot()
	}
}

func BenchmarkFullSnapshot_1000Nodes(b *testing.B) {
	cache := setupBenchCache(1000)
	b.ResetTimer()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		cache.lock.RLock()
		_ = cache.buildFullSnapshotLocked()
		cache.lock.RUnlock()
	}
}

func BenchmarkUpdatePod_1000Nodes(b *testing.B) {
	cache := setupBenchCache(1000)
	pod := makeTestPod("churn-pod", "node-0", "")
	cache.UpdatePod(pod)
	b.ResetTimer()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		cache.UpdatePod(pod)
	}
}

func BenchmarkUpdateNode_1000Nodes(b *testing.B) {
	cache := setupBenchCache(1000)
	node0 := makeTestNode("node-0")
	b.ResetTimer()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		cache.UpdateNode(node0)
	}
}

func BenchmarkSnapshotRead_GetNode_1000Nodes(b *testing.B) {
	cache := setupBenchCache(1000)
	b.ResetTimer()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		snap := cache.GetSnapshot()
		_ = snap.GetNode("node-500")
		_ = snap.IsPVCUsedByPods("default/pvc-0")
	}
}
