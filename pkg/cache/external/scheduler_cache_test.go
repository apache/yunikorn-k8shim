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
	"sync"
	"testing"

	"gotest.tools/v3/assert"
	v1 "k8s.io/api/core/v1"
	schedulingv1 "k8s.io/api/scheduling/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	apis "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	fwk "k8s.io/kube-scheduler/framework"
	"k8s.io/kubernetes/pkg/scheduler/framework"
	"k8s.io/kubernetes/pkg/scheduler/framework/plugins/volumebinding"

	"github.com/apache/yunikorn-k8shim/pkg/client"
	"github.com/apache/yunikorn-k8shim/pkg/plugin/predicates"
)

const (
	host1    = "host0001"
	host2    = "host0002"
	host3    = "host0003"
	nodeUID1 = "Node-UID-00001"
	nodeUID2 = "Node-UID-00002"
	nodeUID3 = "Node-UID-00003"
	podName1 = "pod0001"
	podName2 = "pod0002"
	podName3 = "pod0003"
	podUID1  = "Pod-UID-00001"
	podUID2  = "Pod-UID-00002"
	podUID3  = "Pod-UID-00003"
	pvcName1 = "pvc0001"
	pvcName2 = "pvc0002"
)

// this test verifies that no matter which comes first, pod or node,
// the cache should be updated correctly to contain the correct references
// for assigned pod, it is stored in the cached node too.
func TestAssignedPod(t *testing.T) {
	cache := NewSchedulerCache(client.NewMockedAPIProvider(false).GetAPIs())

	resourceList := make(map[v1.ResourceName]resource.Quantity)
	resourceList[v1.ResourceName("memory")] = *resource.NewQuantity(1024*1000*1000, resource.DecimalSI)
	resourceList[v1.ResourceName("cpu")] = *resource.NewQuantity(10, resource.DecimalSI)

	node := &v1.Node{
		ObjectMeta: apis.ObjectMeta{
			Name:      host1,
			Namespace: "default",
			UID:       nodeUID1,
		},
		Status: v1.NodeStatus{
			Allocatable: resourceList,
		},
		Spec: v1.NodeSpec{
			Unschedulable: true,
		},
	}

	pod := &v1.Pod{
		TypeMeta: apis.TypeMeta{
			Kind:       "Pod",
			APIVersion: "v1",
		},
		ObjectMeta: apis.ObjectMeta{
			Name: podName1,
			UID:  podUID1,
		},
		Spec: v1.PodSpec{
			NodeName: host1,
		},
	}

	testCases := []struct {
		name string
		arg0 any
		arg1 any
	}{
		{"pod first node second", pod, node},
		{"node first pod second", node, pod},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			err := add2Cache(cache, tc.arg0, tc.arg1)
			assert.NilError(t, err, "add object to scheduler cache failed")

			// verify the node is added to cache
			// the cached node has reference to the v1.Node object
			// the cached node has one pod assigned
			cachedNode := cache.GetNode(node.Name)
			assert.Check(t, cachedNode != nil, "host0001 is not found in cache")
			assert.Check(t, cachedNode.Node() != nil, "host0001 exists in cache but the ref to v1.Node doesn't exist")
			assert.Equal(t, cachedNode.Node().Name, node.Name)
			assert.Equal(t, cachedNode.Node().UID, node.UID)
			// nolint:staticcheck
			assert.Equal(t, len(cachedNode.Pods), 1)

			// verify the pod is added to cache
			// the pod should be added to the node as well
			cachedPod := cache.GetPod(podUID1)
			assert.Check(t, cachedPod != nil)
			assert.Equal(t, cachedPod.Name, pod.Name)
			assert.Equal(t, cachedPod.UID, pod.UID)
		})
	}
}

func TestRemovePodWithoutNodeName(t *testing.T) {
	cache := NewSchedulerCache(client.NewMockedAPIProvider(false).GetAPIs())
	cache.removePod(&v1.Pod{Spec: v1.PodSpec{}})
}

// this test verifies that no matter which comes first, pod or node,
// the cache should be updated correctly to contain the correct references
// for unassigned pod, it will not be stored in the cached node.
func TestAddUnassignedPod(t *testing.T) {
	cache := NewSchedulerCache(client.NewMockedAPIProvider(false).GetAPIs())

	resourceList := make(map[v1.ResourceName]resource.Quantity)
	resourceList[v1.ResourceName("memory")] = *resource.NewQuantity(1024*1000*1000, resource.DecimalSI)
	resourceList[v1.ResourceName("cpu")] = *resource.NewQuantity(10, resource.DecimalSI)

	node := &v1.Node{
		ObjectMeta: apis.ObjectMeta{
			Name:      host1,
			Namespace: "default",
			UID:       nodeUID1,
		},
		Status: v1.NodeStatus{
			Allocatable: resourceList,
		},
		Spec: v1.NodeSpec{
			Unschedulable: true,
		},
	}

	pod := &v1.Pod{
		TypeMeta: apis.TypeMeta{
			Kind:       "Pod",
			APIVersion: "v1",
		},
		ObjectMeta: apis.ObjectMeta{
			Name: podName1,
			UID:  podUID1,
		},
		Spec: v1.PodSpec{},
	}

	testCases := []struct {
		name string
		arg0 any
		arg1 any
	}{
		{"pod first node second", pod, node},
		{"node first pod second", node, pod},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			err := add2Cache(cache, tc.arg0, tc.arg1)
			assert.NilError(t, err, "add object to scheduler cache failed")

			// verify the node is added to cache
			// the cached node has reference to the v1.Node object
			// the cached node has no pods assigned
			cachedNode := cache.GetNode(node.Name)
			assert.Check(t, cachedNode != nil, "host0001 is not found in cache")
			assert.Check(t, cachedNode.Node() != nil, "host0001 exists in cache but the ref to v1.Node doesn't exist")
			assert.Equal(t, cachedNode.Node().Name, node.Name)
			assert.Equal(t, cachedNode.Node().UID, node.UID)
			// nolint:staticcheck
			assert.Equal(t, len(cachedNode.Pods), 0)

			// verify the pod is added to cache
			// the pod should be added to the node as well
			cachedPod := cache.GetPod(podUID1)
			assert.Check(t, cachedPod != nil)
			assert.Equal(t, cachedPod.Name, pod.Name)
			assert.Equal(t, cachedPod.UID, pod.UID)
		})
	}
}

func TestUpdateNode(t *testing.T) {
	cache := NewSchedulerCache(client.NewMockedAPIProvider(false).GetAPIs())

	resourceList := make(map[v1.ResourceName]resource.Quantity)
	resourceList[v1.ResourceName("memory")] = *resource.NewQuantity(1024*1000*1000, resource.DecimalSI)
	resourceList[v1.ResourceName("cpu")] = *resource.NewQuantity(10, resource.DecimalSI)

	// old node, state: unschedulable
	oldNode := &v1.Node{
		ObjectMeta: apis.ObjectMeta{
			Name:      host1,
			Namespace: "default",
			UID:       nodeUID1,
		},
		Status: v1.NodeStatus{
			Allocatable: resourceList,
		},
		Spec: v1.NodeSpec{
			Unschedulable: true,
		},
	}

	// old node, state: schedulable
	newNode := &v1.Node{
		ObjectMeta: apis.ObjectMeta{
			Name:      host1,
			Namespace: "default",
			UID:       nodeUID1,
		},
		Status: v1.NodeStatus{
			Allocatable: resourceList,
		},
		Spec: v1.NodeSpec{
			Unschedulable: false,
		},
	}

	// first add the old node
	cache.UpdateNode(oldNode)

	// make sure the node is added to the cache
	nodeInCache := cache.GetNode(host1)
	assert.Assert(t, nodeInCache.Node() != nil)
	assert.Equal(t, nodeInCache.Node().Name, host1)
	assert.Equal(t, nodeInCache.Node().Spec.Unschedulable, true)

	// then update the node
	cache.UpdateNode(newNode)

	// make sure the node in cache also gets updated
	// unschedulable -> schedulable
	assert.Assert(t, nodeInCache.Node() != nil)
	assert.Equal(t, nodeInCache.Node().Name, host1)
	assert.Equal(t, nodeInCache.Node().Spec.Unschedulable, false)

	cache.RemoveNode(newNode)
	assert.Assert(t, cache.nodesInfo.Load() == nil, "nodesInfo list was not invalidated")
}

func TestGetNodesInfo(t *testing.T) {
	cache := NewSchedulerCache(client.NewMockedAPIProvider(false).GetAPIs())
	assert.Assert(t, cache.nodesInfo.Load() == nil)
	node := &v1.Node{
		ObjectMeta: apis.ObjectMeta{
			Name:      host1,
			Namespace: "default",
			UID:       nodeUID1,
		},
		Spec: v1.NodeSpec{
			Unschedulable: true,
		},
	}
	cache.UpdateNode(node)
	assert.Assert(t, cache.nodesInfo.Load() == nil)
	nodesInfo := cache.GetNodesInfo()
	expectHost(t, host1, nodesInfo)

	// update
	updatedNode := &v1.Node{
		ObjectMeta: apis.ObjectMeta{
			Name:      host1,
			Namespace: "default",
			UID:       nodeUID1,
		},
		Spec: v1.NodeSpec{
			Unschedulable: false,
		},
	}
	cache.UpdateNode(updatedNode)
	expectHost(t, host1, nodesInfo)

	// add new
	newNode := &v1.Node{
		ObjectMeta: apis.ObjectMeta{
			Name:      host2,
			Namespace: "default",
			UID:       nodeUID2,
		},
	}
	cache.UpdateNode(newNode)
	assert.Assert(t, cache.nodesInfo.Load() == nil, "nodesInfo list was not invalidated")
	nodesInfo = cache.GetNodesInfo()
	expectHost1AndHost2(t, nodesInfo)

	// remove
	cache.RemoveNode(node)
	assert.Assert(t, cache.nodesInfo.Load() == nil, "nodesInfo list was not invalidated")
	nodesInfo = cache.GetNodesInfo()
	expectHost(t, host2, nodesInfo)
}

//nolint:funlen
func TestGetNodesInfoPodsWithAffinity(t *testing.T) {
	cache := NewSchedulerCache(client.NewMockedAPIProvider(false).GetAPIs())
	assert.Assert(t, cache.nodesInfoPodsWithAffinity.Load() == nil)
	node := &v1.Node{
		ObjectMeta: apis.ObjectMeta{
			Name:      host1,
			Namespace: "default",
			UID:       nodeUID1,
		},
		Spec: v1.NodeSpec{
			Unschedulable: true,
		},
	}
	cache.UpdateNode(node)
	assert.Assert(t, cache.nodesInfoPodsWithAffinity.Load() == nil)
	cache.AssumePod(&v1.Pod{
		TypeMeta: apis.TypeMeta{
			Kind:       "Pod",
			APIVersion: "v1",
		},
		ObjectMeta: apis.ObjectMeta{
			Name: podName1,
			UID:  podUID1,
		},
		Spec: v1.PodSpec{
			Affinity: &v1.Affinity{
				PodAffinity: &v1.PodAffinity{},
			},
			NodeName: host1,
		},
	}, true)
	nodesInfo := cache.GetNodesInfoPodsWithAffinity()
	expectHost(t, host1, nodesInfo)

	// add node + pod
	newNode := &v1.Node{
		ObjectMeta: apis.ObjectMeta{
			Name:      host2,
			Namespace: "default",
			UID:       nodeUID2,
		},
		Spec: v1.NodeSpec{
			Unschedulable: false,
		},
	}
	cache.UpdateNode(newNode)
	assert.Assert(t, cache.nodesInfoPodsWithAffinity.Load() != nil, "adding an empty node must not invalidate the affinity list")
	cache.AssumePod(&v1.Pod{
		TypeMeta: apis.TypeMeta{
			Kind:       "Pod",
			APIVersion: "v1",
		},
		ObjectMeta: apis.ObjectMeta{
			Name: podName2,
			UID:  podUID2,
		},
		Spec: v1.PodSpec{
			Affinity: &v1.Affinity{
				PodAffinity: &v1.PodAffinity{},
			},
			NodeName: host2,
		},
	}, true)
	assert.Assert(t, cache.nodesInfoPodsWithAffinity.Load() == nil, "nodesInfo list was not invalidated")
	nodesInfo = cache.GetNodesInfoPodsWithAffinity()
	expectHost1AndHost2(t, nodesInfo)

	// remove node
	cache.RemoveNode(newNode)
	assert.Assert(t, cache.nodesInfoPodsWithAffinity.Load() == nil, "nodesInfo list was not invalidated")
	nodesInfo = cache.GetNodesInfoPodsWithAffinity()
	expectHost(t, host1, nodesInfo)

	// update node
	updatedNode := &v1.Node{
		ObjectMeta: apis.ObjectMeta{
			Name:      host1,
			Namespace: "default",
			UID:       nodeUID1,
		},
		Spec: v1.NodeSpec{
			Unschedulable: false,
		},
	}
	cache.UpdateNode(updatedNode)
	assert.Assert(t, cache.nodesInfoPodsWithAffinity.Load() != nil, "updating an existing node must not invalidate the affinity list")
	nodesInfo = cache.GetNodesInfoPodsWithAffinity()
	expectHost(t, host1, nodesInfo)

	// add pod
	pod2 := &v1.Pod{
		TypeMeta: apis.TypeMeta{
			Kind:       "Pod",
			APIVersion: "v1",
		},
		ObjectMeta: apis.ObjectMeta{
			Name: podName2,
			UID:  podUID2,
		},
		Spec: v1.PodSpec{
			Affinity: &v1.Affinity{
				PodAffinity: &v1.PodAffinity{},
			},
			NodeName: host1,
		},
	}
	cache.AssumePod(pod2, true)
	assert.Assert(t, cache.nodesInfoPodsWithAffinity.Load() != nil, "adding another affinity pod to a node already in the list must not invalidate it")
	nodesInfo = cache.GetNodesInfoPodsWithAffinity()
	expectHost(t, host1, nodesInfo)

	// remove pod
	cache.RemovePod(pod2)
	assert.Assert(t, cache.nodesInfoPodsWithAffinity.Load() != nil, "removing one of several affinity pods must not invalidate the list")
	nodesInfo = cache.GetNodesInfoPodsWithAffinity()
	expectHost(t, host1, nodesInfo)

	// add & update pod w/o affinity
	pod3 := &v1.Pod{
		TypeMeta: apis.TypeMeta{
			Kind:       "Pod",
			APIVersion: "v1",
		},
		ObjectMeta: apis.ObjectMeta{
			Name: podName2,
			UID:  podUID2,
		},
	}
	nodesInfo = cache.GetNodesInfoPodsWithAffinity()
	expectHost(t, host1, nodesInfo)
	cache.assumePod(pod3, true)
	cache.updatePod(pod3)
	assert.Assert(t, cache.nodesInfoPodsWithAffinity.Load() != nil, "node list was invalidated")

	// add & update pod w/ affinity
	pod4 := &v1.Pod{
		TypeMeta: apis.TypeMeta{
			Kind:       "Pod",
			APIVersion: "v1",
		},
		ObjectMeta: apis.ObjectMeta{
			Name: podName2,
			UID:  podUID2,
		},
		Spec: v1.PodSpec{
			Affinity: &v1.Affinity{
				PodAffinity: &v1.PodAffinity{},
			},
			NodeName: host1,
		},
	}
	nodesInfo = cache.GetNodesInfoPodsWithAffinity()
	expectHost(t, host1, nodesInfo)
	cache.assumePod(pod4, true)
	cache.updatePod(pod4)
	assert.Assert(t, cache.nodesInfoPodsWithAffinity.Load() != nil, "adding an affinity pod to a node already in the list must not invalidate it")
}

//nolint:funlen
func TestGetNodesInfoPodsWithReqAntiAffinity(t *testing.T) {
	cache := NewSchedulerCache(client.NewMockedAPIProvider(false).GetAPIs())
	assert.Assert(t, cache.nodesInfoPodsWithReqAntiAffinity.Load() == nil)
	node := &v1.Node{
		ObjectMeta: apis.ObjectMeta{
			Name:      host1,
			Namespace: "default",
			UID:       nodeUID1,
		},
		Spec: v1.NodeSpec{
			Unschedulable: true,
		},
	}
	cache.UpdateNode(node)
	assert.Assert(t, cache.nodesInfoPodsWithReqAntiAffinity.Load() == nil)
	cache.AssumePod(&v1.Pod{
		TypeMeta: apis.TypeMeta{
			Kind:       "Pod",
			APIVersion: "v1",
		},
		ObjectMeta: apis.ObjectMeta{
			Name: podName1,
			UID:  podUID1,
		},
		Spec: v1.PodSpec{
			Affinity: &v1.Affinity{
				PodAntiAffinity: &v1.PodAntiAffinity{
					RequiredDuringSchedulingIgnoredDuringExecution: []v1.PodAffinityTerm{{}},
				},
			},
			NodeName: host1,
		},
	}, true)
	nodesInfo := cache.GetNodesInfoPodsWithReqAntiAffinity()
	expectHost(t, host1, nodesInfo)

	// add node + pod
	newNode := &v1.Node{
		ObjectMeta: apis.ObjectMeta{
			Name:      host2,
			Namespace: "default",
			UID:       nodeUID2,
		},
		Spec: v1.NodeSpec{
			Unschedulable: false,
		},
	}
	cache.UpdateNode(newNode)
	assert.Assert(t, cache.nodesInfoPodsWithReqAntiAffinity.Load() != nil, "adding an empty node must not invalidate the anti-affinity list")
	cache.AssumePod(&v1.Pod{
		TypeMeta: apis.TypeMeta{
			Kind:       "Pod",
			APIVersion: "v1",
		},
		ObjectMeta: apis.ObjectMeta{
			Name: podName2,
			UID:  podUID2,
		},
		Spec: v1.PodSpec{
			Affinity: &v1.Affinity{
				PodAntiAffinity: &v1.PodAntiAffinity{
					RequiredDuringSchedulingIgnoredDuringExecution: []v1.PodAffinityTerm{{}},
				},
			},
			NodeName: host2,
		},
	}, true)
	assert.Assert(t, cache.nodesInfoPodsWithReqAntiAffinity.Load() == nil, "nodesInfo list was not invalidated")
	nodesInfo = cache.GetNodesInfoPodsWithReqAntiAffinity()
	expectHost1AndHost2(t, nodesInfo)

	// remove node
	cache.RemoveNode(newNode)
	assert.Assert(t, cache.nodesInfoPodsWithReqAntiAffinity.Load() == nil, "nodesInfo list was not invalidated")
	nodesInfo = cache.GetNodesInfoPodsWithReqAntiAffinity()
	expectHost(t, host1, nodesInfo)

	// update node
	updatedNode := &v1.Node{
		ObjectMeta: apis.ObjectMeta{
			Name:      host1,
			Namespace: "default",
			UID:       nodeUID1,
		},
		Spec: v1.NodeSpec{
			Unschedulable: false,
		},
	}
	cache.UpdateNode(updatedNode)
	assert.Assert(t, cache.nodesInfoPodsWithReqAntiAffinity.Load() != nil, "updating an existing node must not invalidate the anti-affinity list")
	nodesInfo = cache.GetNodesInfoPodsWithReqAntiAffinity()
	expectHost(t, host1, nodesInfo)

	// add pod
	pod2 := &v1.Pod{
		TypeMeta: apis.TypeMeta{
			Kind:       "Pod",
			APIVersion: "v1",
		},
		ObjectMeta: apis.ObjectMeta{
			Name: podName2,
			UID:  podUID2,
		},
		Spec: v1.PodSpec{
			Affinity: &v1.Affinity{
				PodAntiAffinity: &v1.PodAntiAffinity{
					RequiredDuringSchedulingIgnoredDuringExecution: []v1.PodAffinityTerm{{}},
				},
			},
			NodeName: host1,
		},
	}
	cache.AssumePod(pod2, true)
	assert.Assert(t, cache.nodesInfoPodsWithReqAntiAffinity.Load() != nil, "adding another anti-affinity pod to a node already in the list must not invalidate it")
	nodesInfo = cache.GetNodesInfoPodsWithReqAntiAffinity()
	expectHost(t, host1, nodesInfo)

	// remove pod
	cache.RemovePod(pod2)
	assert.Assert(t, cache.nodesInfoPodsWithReqAntiAffinity.Load() != nil, "removing one of several anti-affinity pods must not invalidate the list")
	nodesInfo = cache.GetNodesInfoPodsWithReqAntiAffinity()
	expectHost(t, host1, nodesInfo)

	// add & update pod w/o anti-affinity
	pod3 := &v1.Pod{
		TypeMeta: apis.TypeMeta{
			Kind:       "Pod",
			APIVersion: "v1",
		},
		ObjectMeta: apis.ObjectMeta{
			Name: podName2,
			UID:  podUID2,
		},
	}
	nodesInfo = cache.GetNodesInfoPodsWithReqAntiAffinity()
	expectHost(t, host1, nodesInfo)
	cache.assumePod(pod3, true)
	cache.updatePod(pod3)
	assert.Assert(t, cache.nodesInfoPodsWithReqAntiAffinity.Load() != nil, "node list was invalidated")

	// add & update pod w/ anti-affinity
	pod4 := &v1.Pod{
		TypeMeta: apis.TypeMeta{
			Kind:       "Pod",
			APIVersion: "v1",
		},
		ObjectMeta: apis.ObjectMeta{
			Name: podName2,
			UID:  podUID2,
		},
		Spec: v1.PodSpec{
			Affinity: &v1.Affinity{
				PodAntiAffinity: &v1.PodAntiAffinity{
					RequiredDuringSchedulingIgnoredDuringExecution: []v1.PodAffinityTerm{{}},
				},
			},
			NodeName: host1,
		},
	}
	nodesInfo = cache.GetNodesInfoPodsWithReqAntiAffinity()
	expectHost(t, host1, nodesInfo)
	cache.assumePod(pod4, true)
	cache.updatePod(pod4)
	assert.Assert(t, cache.nodesInfoPodsWithReqAntiAffinity.Load() != nil, "adding an anti-affinity pod to a node already in the list must not invalidate it")
}

// TestAffinityListInvalidationBoundaries verifies the cached affinity node list is dropped only
// when a node crosses the boundary between holding zero and some pods with affinity: the first
// affinity pod added and the last one removed, but not the ones in between.
func TestAffinityListInvalidationBoundaries(t *testing.T) {
	cache := NewSchedulerCache(client.NewMockedAPIProvider(false).GetAPIs())
	cache.UpdateNode(&v1.Node{
		ObjectMeta: apis.ObjectMeta{Name: host1, Namespace: "default", UID: nodeUID1},
	})

	podA := &v1.Pod{
		TypeMeta:   apis.TypeMeta{Kind: "Pod", APIVersion: "v1"},
		ObjectMeta: apis.ObjectMeta{Name: podName1, UID: podUID1},
		Spec: v1.PodSpec{
			Affinity: &v1.Affinity{PodAffinity: &v1.PodAffinity{}},
			NodeName: host1,
		},
	}
	podB := &v1.Pod{
		TypeMeta:   apis.TypeMeta{Kind: "Pod", APIVersion: "v1"},
		ObjectMeta: apis.ObjectMeta{Name: podName2, UID: podUID2},
		Spec: v1.PodSpec{
			Affinity: &v1.Affinity{PodAffinity: &v1.PodAffinity{}},
			NodeName: host1,
		},
	}

	// populate the (empty) list so later invalidations are observable
	cache.GetNodesInfoPodsWithAffinity()
	assert.Assert(t, cache.nodesInfoPodsWithAffinity.Load() != nil)

	// first affinity pod: the node joins the list, so it must be invalidated
	cache.AssumePod(podA, true)
	assert.Assert(t, cache.nodesInfoPodsWithAffinity.Load() == nil, "first affinity pod on a node must invalidate the list")
	cache.GetNodesInfoPodsWithAffinity()

	// second affinity pod on the same node: membership unchanged
	cache.AssumePod(podB, true)
	assert.Assert(t, cache.nodesInfoPodsWithAffinity.Load() != nil, "second affinity pod must not invalidate the list")

	// removing a non-last affinity pod: membership unchanged
	cache.RemovePod(podB)
	assert.Assert(t, cache.nodesInfoPodsWithAffinity.Load() != nil, "removing a non-last affinity pod must not invalidate the list")

	// removing the last affinity pod: the node leaves the list, so it must be invalidated
	cache.RemovePod(podA)
	assert.Assert(t, cache.nodesInfoPodsWithAffinity.Load() == nil, "removing the last affinity pod must invalidate the list")
}

// TestReqAntiAffinityListInvalidationBoundaries is the required anti-affinity counterpart of
// TestAffinityListInvalidationBoundaries.
func TestReqAntiAffinityListInvalidationBoundaries(t *testing.T) {
	cache := NewSchedulerCache(client.NewMockedAPIProvider(false).GetAPIs())
	cache.UpdateNode(&v1.Node{
		ObjectMeta: apis.ObjectMeta{Name: host1, Namespace: "default", UID: nodeUID1},
	})

	reqAntiAffinity := &v1.Affinity{
		PodAntiAffinity: &v1.PodAntiAffinity{
			RequiredDuringSchedulingIgnoredDuringExecution: []v1.PodAffinityTerm{{}},
		},
	}
	podA := &v1.Pod{
		TypeMeta:   apis.TypeMeta{Kind: "Pod", APIVersion: "v1"},
		ObjectMeta: apis.ObjectMeta{Name: podName1, UID: podUID1},
		Spec:       v1.PodSpec{Affinity: reqAntiAffinity, NodeName: host1},
	}
	podB := &v1.Pod{
		TypeMeta:   apis.TypeMeta{Kind: "Pod", APIVersion: "v1"},
		ObjectMeta: apis.ObjectMeta{Name: podName2, UID: podUID2},
		Spec:       v1.PodSpec{Affinity: reqAntiAffinity, NodeName: host1},
	}

	cache.GetNodesInfoPodsWithReqAntiAffinity()
	assert.Assert(t, cache.nodesInfoPodsWithReqAntiAffinity.Load() != nil)

	cache.AssumePod(podA, true)
	assert.Assert(t, cache.nodesInfoPodsWithReqAntiAffinity.Load() == nil, "first anti-affinity pod on a node must invalidate the list")
	cache.GetNodesInfoPodsWithReqAntiAffinity()

	cache.AssumePod(podB, true)
	assert.Assert(t, cache.nodesInfoPodsWithReqAntiAffinity.Load() != nil, "second anti-affinity pod must not invalidate the list")

	cache.RemovePod(podB)
	assert.Assert(t, cache.nodesInfoPodsWithReqAntiAffinity.Load() != nil, "removing a non-last anti-affinity pod must not invalidate the list")

	cache.RemovePod(podA)
	assert.Assert(t, cache.nodesInfoPodsWithReqAntiAffinity.Load() == nil, "removing the last anti-affinity pod must invalidate the list")
}

// TestReqNonHostScopedAntiAffinityListInvalidationBoundaries is the required non host scoped
// anti-affinity counterpart of TestAffinityListInvalidationBoundaries.
func TestReqNonHostScopedAntiAffinityListInvalidationBoundaries(t *testing.T) {
	// ensure required K8s feature gates are enabled
	predicates.EnableOptionalKubernetesFeatureGates()

	cache := NewSchedulerCache(client.NewMockedAPIProvider(false).GetAPIs())
	cache.UpdateNode(&v1.Node{
		ObjectMeta: apis.ObjectMeta{Name: host1, Namespace: "default", UID: nodeUID1},
	})

	podA := newTestPodWithAntiAffinity(podName1, host1, podUID1, v1.LabelTopologyRegion)
	podB := newTestPodWithAntiAffinity(podName2, host1, podUID2, v1.LabelTopologyRegion)

	cache.GetNodesInfoPodsWithRequiredNonHostScopedAntiAffinity()
	assert.Assert(t, cache.nodesInfoPodsWithRequiredNonHostScopedAntiAffinity.Load() != nil)

	cache.AssumePod(podA, true)
	assert.Assert(t, cache.nodesInfoPodsWithRequiredNonHostScopedAntiAffinity.Load() == nil, "first non host scoped anti-affinity pod on a node must invalidate the list")
	cache.GetNodesInfoPodsWithRequiredNonHostScopedAntiAffinity()

	cache.AssumePod(podB, true)
	assert.Assert(t, cache.nodesInfoPodsWithRequiredNonHostScopedAntiAffinity.Load() != nil, "second non host scoped anti-affinity pod must not invalidate the list")

	cache.RemovePod(podB)
	assert.Assert(t, cache.nodesInfoPodsWithRequiredNonHostScopedAntiAffinity.Load() != nil, "removing a non-last non host scoped anti-affinity pod must not invalidate the list")

	cache.RemovePod(podA)
	assert.Assert(t, cache.nodesInfoPodsWithRequiredNonHostScopedAntiAffinity.Load() == nil, "removing the last non host scoped anti-affinity pod must invalidate the list")
}

func TestGetNodesInfoConcurrentPopulation(t *testing.T) {
	cache := NewSchedulerCache(client.NewMockedAPIProvider(false).GetAPIs())
	cache.UpdateNode(&v1.Node{
		ObjectMeta: apis.ObjectMeta{
			Name:      host1,
			Namespace: "default",
			UID:       nodeUID1,
		},
	})
	cache.AssumePod(&v1.Pod{
		TypeMeta: apis.TypeMeta{
			Kind:       "Pod",
			APIVersion: "v1",
		},
		ObjectMeta: apis.ObjectMeta{
			Name: podName1,
			UID:  podUID1,
		},
		Spec: v1.PodSpec{
			Affinity: &v1.Affinity{
				PodAntiAffinity: &v1.PodAntiAffinity{
					RequiredDuringSchedulingIgnoredDuringExecution: []v1.PodAffinityTerm{{}},
				},
			},
			NodeName: host1,
		},
	}, true)
	node2 := &v1.Node{
		ObjectMeta: apis.ObjectMeta{
			Name:      host2,
			Namespace: "default",
			UID:       nodeUID2,
		},
	}

	// adding and removing an empty node only invalidates the full node list: node2 holds no
	// affinity pods, so the two affinity lists keep their single entry (host1) across every round
	const rounds = 5
	for range rounds {
		cache.UpdateNode(node2)
		assertConcurrentReads(t, cache, 2)
		cache.RemoveNode(node2)
		assertConcurrentReads(t, cache, 1)
	}
}

type nodeListSizes struct {
	all                 int
	withAffinity        int
	withReqAntiAffinity int
}

// assertConcurrentReads populates the cached node lists the way the predicate shared lister does:
// from several goroutines at once, holding nothing but the read lock.
func assertConcurrentReads(t *testing.T, cache *SchedulerCache, expectedNodes int) {
	t.Helper()
	const readers = 8
	seen := make([]nodeListSizes, readers)
	start := make(chan struct{})
	var wg sync.WaitGroup
	for i := range readers {
		wg.Go(func() {
			<-start
			cache.LockForReads()
			defer cache.UnlockForReads()
			seen[i] = nodeListSizes{
				all:                 len(cache.GetNodesInfo()),
				withAffinity:        len(cache.GetNodesInfoPodsWithAffinity()),
				withReqAntiAffinity: len(cache.GetNodesInfoPodsWithReqAntiAffinity()),
			}
		})
	}
	close(start)
	wg.Wait()

	// host1 holds the only pod, and a required anti-affinity term counts as affinity as well
	want := nodeListSizes{all: expectedNodes, withAffinity: 1, withReqAntiAffinity: 1}
	for _, got := range seen {
		assert.Equal(t, want, got, "reader saw a different set of node lists")
	}
}

func TestGetNodesInfoPodsWithReqNonHostScopedAntiAffinity(t *testing.T) {
	// ensure required K8s feature gates are enabled
	predicates.EnableOptionalKubernetesFeatureGates()

	cache := NewSchedulerCache(client.NewMockedAPIProvider(false).GetAPIs())

	node := newTestNode(host1, "default", nodeUID1)
	nodeInfo := framework.NewNodeInfo()
	nodeInfo.SetNode(node)

	newNode := newTestNode(host2, "default", nodeUID2)
	newNodeInfo := framework.NewNodeInfo()
	newNodeInfo.SetNode(newNode)

	newNode1 := newTestNode(host3, "default", nodeUID3)
	newNodeInfo1 := framework.NewNodeInfo()
	newNodeInfo1.SetNode(newNode1)

	tests := []struct {
		name             string
		pod              *v1.Pod
		node             *v1.Node
		expectedNodeInfo []fwk.NodeInfo
	}{
		{"a pod with anti affinity - region as topology key", newTestPodWithAntiAffinity(podName1, host1, podUID1, v1.LabelTopologyRegion), node, []fwk.NodeInfo{nodeInfo}},
		{"another pod with anti affinity - zone as topology key", newTestPodWithAntiAffinity(podName2, host2, podUID2, v1.LabelTopologyZone), newNode, []fwk.NodeInfo{nodeInfo, newNodeInfo}},
		{"another pod with anti affinity - hostname as topology key", newTestPodWithAntiAffinity(podName3, host3, podUID3, v1.LabelHostname), newNode1, []fwk.NodeInfo{nodeInfo, newNodeInfo}},
		{"another pod without anti affinity", newTestPod(podName3, podUID3), newNode1, []fwk.NodeInfo{nodeInfo, newNodeInfo}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			cache.UpdateNode(test.node)
			cache.AssumePod(test.pod, true)
			assertNodes(t, cache.GetNodesInfoPodsWithRequiredNonHostScopedAntiAffinity(), test.expectedNodeInfo)
		})
	}
}

func TestUpdateNonExistNode(t *testing.T) {
	cache := NewSchedulerCache(client.NewMockedAPIProvider(false).GetAPIs())

	resourceList := make(map[v1.ResourceName]resource.Quantity)
	resourceList[v1.ResourceName("memory")] = *resource.NewQuantity(1024*1000*1000, resource.DecimalSI)
	resourceList[v1.ResourceName("cpu")] = *resource.NewQuantity(10, resource.DecimalSI)

	// old node, state: schedulable
	newNode := &v1.Node{
		ObjectMeta: apis.ObjectMeta{
			Name:      host1,
			Namespace: "default",
			UID:       nodeUID1,
		},
		Status: v1.NodeStatus{
			Allocatable: resourceList,
		},
		Spec: v1.NodeSpec{
			Unschedulable: false,
		},
	}

	cache.UpdateNode(newNode)

	nodeInCache := cache.GetNode(host1)
	assert.Assert(t, nodeInCache.Node() != nil)
	assert.Equal(t, nodeInCache.Node().Name, host1)
	assert.Equal(t, nodeInCache.Node().Spec.Unschedulable, false)
}

func add2Cache(cache *SchedulerCache, objects ...any) error {
	for _, obj := range objects {
		switch podOrNode := obj.(type) {
		case *v1.Node:
			cache.UpdateNode(podOrNode)
		case *v1.Pod:
			cache.UpdatePod(podOrNode)
		default:
			return fmt.Errorf("unknown object type")
		}
	}
	return nil
}

func TestGetNodesInfoMap(t *testing.T) {
	// empty map
	cache := NewSchedulerCache(client.NewMockedAPIProvider(false).GetAPIs())
	ref := cache.GetNodesInfoMap()
	assert.Equal(t, len(ref), 0)

	for i := range 10 {
		cache.UpdateNode(&v1.Node{
			ObjectMeta: apis.ObjectMeta{
				Name: fmt.Sprintf("node-%d", i),
				Labels: map[string]string{
					"a": "a1",
					"b": "b1",
				},
				Annotations: map[string]string{
					"a": "a1",
					"b": "b1",
					"c": "c1",
				},
			},
		})
	}

	ref = cache.GetNodesInfoMap()
	assert.Equal(t, len(ref), 10)
	for k, v := range ref {
		assert.Assert(t, v.Node() != nil, "node %s should not be nil", k)
		assert.Equal(t, len(v.Node().Labels), 2)
		assert.Equal(t, len(v.Node().Annotations), 3)
	}
}

func TestUpdatePod(t *testing.T) {
	cache := NewSchedulerCache(client.NewMockedAPIProvider(false).GetAPIs())
	resourceList := make(map[v1.ResourceName]resource.Quantity)
	resourceList[v1.ResourceName("memory")] = *resource.NewQuantity(1024*1000*1000, resource.DecimalSI)
	resourceList[v1.ResourceName("cpu")] = *resource.NewQuantity(10, resource.DecimalSI)
	node1 := &v1.Node{
		ObjectMeta: apis.ObjectMeta{
			Name:      host1,
			Namespace: "default",
			UID:       nodeUID1,
		},
		Status: v1.NodeStatus{
			Allocatable: resourceList,
		},
		Spec: v1.NodeSpec{
			Unschedulable: false,
		},
	}
	node2 := &v1.Node{
		ObjectMeta: apis.ObjectMeta{
			Name:      host2,
			Namespace: "default",
			UID:       nodeUID2,
		},
		Status: v1.NodeStatus{
			Allocatable: resourceList,
		},
		Spec: v1.NodeSpec{
			Unschedulable: false,
		},
	}

	cache.UpdateNode(node1)
	cache.UpdateNode(node2)

	podTemplate := &v1.Pod{
		TypeMeta: apis.TypeMeta{
			Kind:       "Pod",
			APIVersion: "v1",
		},
		ObjectMeta: apis.ObjectMeta{
			Annotations: map[string]string{"state": "new"},
		},
		Spec: v1.PodSpec{},
	}

	pod1 := podTemplate.DeepCopy()
	pod1.Name = podName1
	pod1.UID = podUID1
	cache.UpdatePod(pod1)
	assert.Equal(t, len(cache.podsMap), 1, "wrong pod count after add of pod1")
	pod := cache.GetPod(podUID1)
	assert.Check(t, pod != nil, "pod1 not found")

	// update of non-existent pod should be equivalent to an add
	pod2 := podTemplate.DeepCopy()
	pod2.Name = podName2
	pod2.UID = podUID2
	cache.UpdatePod(pod2)
	assert.Equal(t, len(cache.podsMap), 2, "wrong pod count after add of pod2")
	pod = cache.GetPod(podUID2)
	assert.Check(t, pod != nil, "pod2 not found")

	// normal pod update should succeed
	pod1Copy := pod1.DeepCopy()
	pod1Copy.Annotations["state"] = "updated"
	cache.UpdatePod(pod1Copy)
	found := cache.GetPod(podUID1)
	assert.Check(t, found != nil, "pod1 not found")
	assert.Equal(t, found.GetAnnotations()["state"], "updated", "wrong state after update")
	cache.RemovePod(pod1Copy)

	// assumed pod should still be assumed if node changes
	pod1.Spec.NodeName = node1.Name
	cache.UpdatePod(pod1)
	cache.AssumePod(pod1, true)
	assert.Check(t, cache.isAssumedPod(podUID1), "pod is not assumed")
	pod1Copy = pod1.DeepCopy()
	pod1Copy.Spec.NodeName = node2.Name
	cache.UpdatePod(pod1Copy)
	assert.Check(t, cache.isAssumedPod(podUID1), "pod is not assumed after re-add")

	// unassumed pod should survive node changing without crashing
	pod3 := podTemplate.DeepCopy()
	pod3.Name = "pod00003"
	pod3.UID = "Pod-UID-00003"
	pod3.Spec.NodeName = "orig-node"
	cache.UpdatePod(pod3)
	pod3Copy := pod3.DeepCopy()
	pod3Copy.Spec.NodeName = "new-node"
	cache.UpdatePod(pod3Copy)
	pod3Result := cache.GetPod("Pod-UID-00003")
	assert.Check(t, pod3Result != nil, "unable to get pod3")
	assert.Equal(t, pod3Result.Spec.NodeName, "new-node", "node name not updated")
}

// With pod-level request defaulting disabled, a resize can increase the
// pod budget for one resource and the container request for the other.
func TestMixedPodResize(t *testing.T) {
	predicates.EnableOptionalKubernetesFeatureGates()
	requests := func(cpu, memory string) v1.ResourceList {
		return v1.ResourceList{v1.ResourceCPU: resource.MustParse(cpu), v1.ResourceMemory: resource.MustParse(memory)}
	}
	for _, tc := range []struct {
		name                        string
		budget, container, previous v1.ResourceList
	}{
		{"pod CPU", v1.ResourceList{v1.ResourceCPU: resource.MustParse("1250m")}, requests("500m", "896Mi"), requests("600m", "256Mi")},
		{"pod memory", v1.ResourceList{v1.ResourceMemory: resource.MustParse("896Mi")}, requests("1250m", "256Mi"), requests("500m", "384Mi")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cache := NewSchedulerCache(client.NewMockedAPIProvider(false).GetAPIs())
			cache.UpdateNode(newTestNode(host1, "default", nodeUID1))
			pod := newTestPod(podName1, podUID1)
			pod.Spec.NodeName = host1
			pod.Spec.Resources = &v1.ResourceRequirements{Requests: tc.budget}
			pod.Spec.Containers = []v1.Container{{Name: "app", Resources: v1.ResourceRequirements{Requests: tc.container}}}
			pod.Status.Phase = v1.PodRunning
			pod.Status.AllocatedResources = tc.previous.DeepCopy()
			pod.Status.Resources = &v1.ResourceRequirements{Requests: tc.previous.DeepCopy()}

			check := func(want v1.ResourceList) {
				t.Helper()
				before := pod.DeepCopy()
				assert.Assert(t, cache.UpdatePod(pod))
				node := cache.GetNode(host1)
				assert.Equal(t, node.Requested.MilliCPU, want.Cpu().MilliValue())
				assert.Equal(t, node.Requested.Memory, want.Memory().Value())
				assert.Equal(t, node.NonZeroRequested.MilliCPU, node.Requested.MilliCPU)
				assert.Equal(t, node.NonZeroRequested.Memory, node.Requested.Memory)
				assert.Equal(t, len(node.Pods), 1)
				assert.Assert(t, node.Pods[0].GetPod() == pod)
				assert.DeepEqual(t, pod, before)
			}
			target := requests("1250m", "896Mi")
			check(target)
			pod = pod.DeepCopy()
			pod.Status.Conditions = []v1.PodCondition{{Type: v1.PodResizePending, Status: v1.ConditionTrue, Reason: v1.PodReasonDeferred}}
			check(target)
			// Removing a victim from a snapshot must release the same amount.
			snapshot := cache.GetNode(host1).SnapshotConcrete()
			assert.NilError(t, snapshot.RemovePod(cache.klogger, pod))
			assert.Equal(t, snapshot.Requested.MilliCPU, int64(0))
			assert.Equal(t, snapshot.Requested.Memory, int64(0))
			pod = pod.DeepCopy()
			pod.Status.Conditions[0].Reason = v1.PodReasonInfeasible
			check(tc.previous)
			cache.RemovePod(pod)
			assert.Equal(t, cache.GetNode(host1).Requested.MilliCPU, int64(0))
			assert.Equal(t, cache.GetNode(host1).Requested.Memory, int64(0))
		})
	}
}

// this test verifies that an update for an assumed pod which does not carry a node name keeps
// the assumed assignment, and that the pod of the update itself is left untouched as it can be
// owned by the informer cache
func TestUpdateAssumedPod(t *testing.T) {
	cache := NewSchedulerCache(client.NewMockedAPIProvider(false).GetAPIs())
	cache.UpdateNode(newTestNode(host1, "default", nodeUID1))

	pod := newTestPod(podName1, podUID1)
	cache.UpdatePod(pod)

	assumedPod := pod.DeepCopy()
	assumedPod.Spec.NodeName = host1
	cache.AssumePod(assumedPod, true)
	assert.Check(t, cache.IsAssumedPod(podUID1), "pod is not assumed")

	// the pod is not assigned in the cluster yet, the assumed assignment must survive the update
	updatedPod := pod.DeepCopy()
	cache.UpdatePod(updatedPod)
	assert.Check(t, cache.IsAssumedPod(podUID1), "pod is not assumed after update")
	assert.Equal(t, cache.GetPod(podUID1).Spec.NodeName, host1, "assumed pod lost its node assignment")
	assert.Equal(t, cache.assignedPods[podUID1], host1, "assumed pod is not in the assigned pods")
	// nolint:staticcheck
	assert.Equal(t, len(cache.GetNode(host1).Pods), 1, "assumed pod is not added to the node")
	assert.Equal(t, updatedPod.Spec.NodeName, "", "pod of the update was modified")
}

// this test verifies that forgetting an assumed pod reverts the node assignment which was made
// when the pod was assumed: the bind never happened so the pod must be unassigned in the cache,
// and an update for the still unassigned pod must not bring the assignment back
func TestForgetPod(t *testing.T) {
	cache := NewSchedulerCache(client.NewMockedAPIProvider(false).GetAPIs())
	cache.UpdateNode(newTestNode(host1, "default", nodeUID1))

	pod := newTestPod(podName1, podUID1)
	cache.UpdatePod(pod)

	assumedPod := pod.DeepCopy()
	assumedPod.Spec.NodeName = host1
	cache.AssumePod(assumedPod, true)
	assert.Check(t, cache.IsAssumedPod(podUID1), "pod is not assumed")
	assert.Equal(t, cache.GetPod(podUID1).Spec.NodeName, host1, "assumed pod is not assigned to the node")
	// nolint:staticcheck
	assert.Equal(t, len(cache.GetNode(host1).Pods), 1, "assumed pod is not added to the node")

	// the bind failed: the assignment must be reverted
	cache.ForgetPod(cache.GetPod(podUID1))
	assert.Check(t, !cache.IsAssumedPod(podUID1), "pod is still assumed after forget")
	assert.Equal(t, cache.GetPod(podUID1).Spec.NodeName, "", "forgotten pod is still assigned to a node")
	assert.Equal(t, len(cache.assignedPods), 0, "forgotten pod is still in the assigned pods")
	// nolint:staticcheck
	assert.Equal(t, len(cache.GetNode(host1).Pods), 0, "forgotten pod is still added to the node")

	// an update for the pod, which is still unassigned in the cluster, must not restore the
	// assignment: the pod would be recovered as an existing allocation on the node
	updatedPod := pod.DeepCopy()
	cache.UpdatePod(updatedPod)
	assert.Equal(t, cache.GetPod(podUID1).Spec.NodeName, "", "update restored the node assignment")
	assert.Equal(t, len(cache.assignedPods), 0, "update restored the assigned pods entry")
	// nolint:staticcheck
	assert.Equal(t, len(cache.GetNode(host1).Pods), 0, "update added the pod back to the node")

	// forget of a pod that is not assumed must not change anything
	cache.ForgetPod(cache.GetPod(podUID1))
	assert.Equal(t, cache.GetPod(podUID1).Spec.NodeName, "", "forgotten pod is assigned to a node")
	assert.Equal(t, len(cache.podsMap), 1, "wrong pod count after second forget")
}

// this test verifies that forgetting a pod which is bound in the cluster, and thus is not assumed
// anymore, leaves the node assignment in place
func TestForgetBoundPod(t *testing.T) {
	cache := NewSchedulerCache(client.NewMockedAPIProvider(false).GetAPIs())
	cache.UpdateNode(newTestNode(host1, "default", nodeUID1))

	pod := newTestPod(podName1, podUID1)
	pod.Spec.NodeName = host1
	pod.Status.Phase = v1.PodRunning
	cache.UpdatePod(pod)
	assert.Check(t, !cache.IsAssumedPod(podUID1), "running pod is assumed")

	cache.ForgetPod(cache.GetPod(podUID1))
	assert.Equal(t, cache.GetPod(podUID1).Spec.NodeName, host1, "bound pod lost its node assignment")
	assert.Equal(t, cache.assignedPods[podUID1], host1, "bound pod is not in the assigned pods")
	// nolint:staticcheck
	assert.Equal(t, len(cache.GetNode(host1).Pods), 1, "bound pod is not added to the node")
}

// newTestNode returns a node with the given name, namespace, uid and enough capacity for the test pods
func newTestNode(name, namespace string, uid types.UID) *v1.Node {
	resourceList := make(map[v1.ResourceName]resource.Quantity)
	resourceList[v1.ResourceName("memory")] = *resource.NewQuantity(1024*1000*1000, resource.DecimalSI)
	resourceList[v1.ResourceName("cpu")] = *resource.NewQuantity(10, resource.DecimalSI)
	return &v1.Node{
		ObjectMeta: apis.ObjectMeta{
			Name:      name,
			Namespace: namespace,
			UID:       uid,
		},
		Status: v1.NodeStatus{
			Allocatable: resourceList,
		},
		Spec: v1.NodeSpec{
			Unschedulable: false,
		},
	}
}

// newTestPod returns an unassigned pod with the given name and uid
func newTestPod(name string, uid types.UID) *v1.Pod {
	return &v1.Pod{
		TypeMeta: apis.TypeMeta{
			Kind:       "Pod",
			APIVersion: "v1",
		},
		ObjectMeta: apis.ObjectMeta{
			Name:      name,
			Namespace: "default",
			UID:       uid,
		},
		Spec: v1.PodSpec{},
	}
}

func newTestPodWithAntiAffinity(name, node string, uid types.UID, topologyKey string) *v1.Pod {
	pod := newTestPod(name, uid)
	pod.Spec = v1.PodSpec{
		Affinity: &v1.Affinity{
			PodAntiAffinity: &v1.PodAntiAffinity{
				RequiredDuringSchedulingIgnoredDuringExecution: []v1.PodAffinityTerm{{
					TopologyKey: topologyKey,
				}},
			},
		},
		NodeName: node,
	}
	return pod
}

func TestRemovePod(t *testing.T) {
	// ensure required K8s feature gates are enabled
	predicates.EnableOptionalKubernetesFeatureGates()
	cache := NewSchedulerCache(client.NewMockedAPIProvider(false).GetAPIs())

	pod1 := &v1.Pod{
		TypeMeta: apis.TypeMeta{
			Kind:       "Pod",
			APIVersion: "v1",
		},
		ObjectMeta: apis.ObjectMeta{
			Name:        podName1,
			UID:         podUID1,
			Annotations: map[string]string{"state": "new"},
		},
		Spec: v1.PodSpec{},
	}

	// add pod1
	cache.UpdatePod(pod1)
	assert.Equal(t, len(cache.podsMap), 1, "wrong pod count after add of pod1")
	pod := cache.GetPod(podUID1)
	assert.Check(t, pod != nil, "pod1 not found")

	// remove pod1
	cache.RemovePod(pod1)
	pod = cache.GetPod(podUID1)
	assert.Check(t, pod == nil, "pod1 still found")
	assert.Equal(t, len(cache.podsMap), 0, "wrong pod count after remove of pod1")

	// again, with assigned node
	pod1.Spec.NodeName = "test-node-remove"
	cache.UpdatePod(pod1)
	assert.Equal(t, len(cache.podsMap), 1, "wrong pod count after add of pod1 with node")
	pod = cache.GetPod(podUID1)
	assert.Check(t, pod != nil, "pod1 not found")

	// remove pod1
	cache.RemovePod(pod1)
	pod = cache.GetPod(podUID1)
	assert.Check(t, pod == nil, "pod1 still found")
	assert.Equal(t, len(cache.podsMap), 0, "wrong pod count after remove of pod1 with node")

	// removal of pod added to synthetic node should succeed
	pod1.Spec.NodeName = "unknown-node"
	cache.UpdatePod(pod1)
	assert.Equal(t, len(cache.podsMap), 1, "wrong pod count after add of pod1 with synthetic node")
	cache.RemovePod(pod1)
	assert.Equal(t, len(cache.podsMap), 0, "wrong pod count after remove of pod1 with synthetic node")

	// verify removal again doesn't crash
	cache.RemovePod(pod1)
	assert.Equal(t, len(cache.podsMap), 0, "wrong pod count after remove of pod1 with synthetic node")

	// verify removal of pod with unknown node doesn't crash
	pod1.Spec.NodeName = "missing-node"
	cache.RemovePod(pod1)

	nonHostScopedPodNode := newTestNode(host2, "default", nodeUID2)
	cache.UpdateNode(nonHostScopedPodNode)
	nonHostScopedPod := newTestPodWithAntiAffinity(podName1, host2, podUID1, v1.LabelTopologyRegion)
	cache.AssumePod(nonHostScopedPod, true)
	assert.Check(t, len(cache.GetNodesInfoPodsWithRequiredNonHostScopedAntiAffinity()) == 1, "wrong pod count after add of pod1")

	// Host scoped pod should not make it to the cache and does not reset the cache at all
	hostScopedPodNode := newTestPodWithAntiAffinity(podName3, host2, podUID3, v1.LabelHostname)
	cache.AssumePod(hostScopedPodNode, true)
	assert.Check(t, cache.nodesInfoPodsWithRequiredNonHostScopedAntiAffinity.Load() != nil, "wrong pod count after add of pod1")

	cache.RemovePod(nonHostScopedPod)
	assert.Check(t, len(cache.GetNodesInfoPodsWithRequiredNonHostScopedAntiAffinity()) == 0, "wrong pod count after add of pod1")

	// Host scoped pod should not make it to the cache
	hostScopedPodNode1 := newTestPodWithAntiAffinity(podName1, host2, podUID1, v1.LabelHostname)
	cache.AssumePod(hostScopedPodNode1, true)
	assert.Check(t, len(cache.GetNodesInfoPodsWithRequiredNonHostScopedAntiAffinity()) == 0, "wrong pod count after add of pod1")
}

func TestUpdatePriorityClass(t *testing.T) {
	cache := NewSchedulerCache(client.NewMockedAPIProvider(false).GetAPIs())
	pc := &schedulingv1.PriorityClass{
		ObjectMeta: apis.ObjectMeta{
			Name: "class001",
			UID:  "Class-UID-00001",
		},
		Value: 10,
	}
	pc2 := &schedulingv1.PriorityClass{
		ObjectMeta: apis.ObjectMeta{
			Name: "class001",
			UID:  "Class-UID-00001",
		},
		Value: 20,
	}

	cache.UpdatePriorityClass(pc)
	cache.UpdatePriorityClass(pc2)

	result := cache.GetPriorityClass("class001")
	assert.Assert(t, result != nil)
	assert.Equal(t, result.Value, int32(20))
}

func TestRemovePriorityClass(t *testing.T) {
	cache := NewSchedulerCache(client.NewMockedAPIProvider(false).GetAPIs())
	pc := &schedulingv1.PriorityClass{
		ObjectMeta: apis.ObjectMeta{
			Name: "class001",
			UID:  "Class-UID-00001",
		},
		Value: 10,
	}

	cache.UpdatePriorityClass(pc)
	result := cache.GetPriorityClass("class001")
	assert.Assert(t, result != nil)
	assert.Equal(t, result.Value, int32(10))

	cache.RemovePriorityClass(pc)
	result = cache.GetPriorityClass("class001")
	assert.Assert(t, result == nil)
}

func TestGetSchedulerCacheDao(t *testing.T) {
	cache := NewSchedulerCache(client.NewMockedAPIProvider(false).GetAPIs())

	// test empty
	dao := cache.GetSchedulerCacheDao()
	assert.Equal(t, len(dao.Nodes), 0)
	assert.Equal(t, len(dao.Pods), 0)
	assert.Equal(t, len(dao.PriorityClasses), 0)
	assert.Equal(t, len(dao.SchedulingPods), 0)
	assert.Equal(t, dao.Statistics.Nodes, 0)
	assert.Equal(t, dao.Statistics.Pods, 0)
	assert.Equal(t, dao.Statistics.PriorityClasses, 0)
	assert.Equal(t, dao.Statistics.Assumed, 0)
	assert.Equal(t, dao.Statistics.PodsAssigned, 0)

	resourceList := make(map[v1.ResourceName]resource.Quantity)
	resourceList[v1.ResourceName("memory")] = *resource.NewQuantity(1024*1000*1000, resource.DecimalSI)
	resourceList[v1.ResourceName("cpu")] = *resource.NewQuantity(10, resource.DecimalSI)
	node := &v1.Node{
		ObjectMeta: apis.ObjectMeta{
			Name:      host1,
			Namespace: "default",
			UID:       nodeUID1,
		},
		Status: v1.NodeStatus{
			Allocatable: resourceList,
		},
		Spec: v1.NodeSpec{
			Unschedulable: false,
		},
	}
	pod := &v1.Pod{
		TypeMeta: apis.TypeMeta{
			Kind:       "Pod",
			APIVersion: "v1",
		},
		ObjectMeta: apis.ObjectMeta{
			Namespace: "test",
			Name:      podName1,
			UID:       podUID1,
		},
		Spec: v1.PodSpec{},
	}
	pc := &schedulingv1.PriorityClass{
		ObjectMeta: apis.ObjectMeta{
			Name: "class001",
			UID:  "Class-UID-00001",
		},
		Value: 10,
	}

	cache.UpdateNode(node)
	cache.UpdatePod(pod)
	cache.UpdatePriorityClass(pc)

	// test with data
	dao = cache.GetSchedulerCacheDao()
	assert.Equal(t, len(dao.Nodes), 1)
	nodeDao, ok := dao.Nodes[host1]
	assert.Assert(t, ok)
	assert.DeepEqual(t, *nodeDao.Allocatable.Memory(), resourceList["memory"])
	assert.DeepEqual(t, *nodeDao.Allocatable.Cpu(), resourceList["cpu"])
	assert.Equal(t, len(dao.Pods), 1)
	podDao, ok := dao.Pods["test/pod0001"]
	assert.Assert(t, ok)
	assert.Equal(t, string(podDao.UID), podUID1)
	assert.Equal(t, len(dao.PriorityClasses), 1)
	pcDao, ok := dao.PriorityClasses["class001"]
	assert.Assert(t, ok)
	assert.Equal(t, pcDao.Value, int32(10))
	assert.Equal(t, len(dao.SchedulingPods), 1)
	psDao, ok := dao.SchedulingPods["test/pod0001"]
	assert.Assert(t, ok)
	assert.Equal(t, string(psDao.UID), podUID1)
	assert.Equal(t, dao.Statistics.Nodes, 1)
	assert.Equal(t, dao.Statistics.Pods, 1)
	assert.Equal(t, dao.Statistics.PriorityClasses, 1)
	assert.Equal(t, dao.Statistics.Assumed, 0)
	assert.Equal(t, dao.Statistics.PodsAssigned, 0)
}

func expectHost1AndHost2(t *testing.T, nodesInfo []fwk.NodeInfo) {
	assert.Assert(t, nodesInfo != nil, "nodesInfo list was not created")
	assert.Equal(t, 2, len(nodesInfo), "nodesInfo list size")
	m := make(map[string]bool)
	for _, info := range nodesInfo {
		m[info.Node().Name] = true
	}
	assert.Equal(t, true, m[host1], "node not found")
	assert.Equal(t, true, m[host2], "node not found")
}

func expectHost(t *testing.T, host string, nodesInfo []fwk.NodeInfo) {
	assert.Assert(t, nodesInfo != nil, "nodes list was not created or got deleted")
	assert.Equal(t, 1, len(nodesInfo), "nodes list size")
	assert.Equal(t, host, nodesInfo[0].Node().Name)
}

func TestUpdatePVCRefCounts(t *testing.T) {
	cache := NewSchedulerCache(client.NewMockedAPIProvider(false).GetAPIs())
	resourceList := make(map[v1.ResourceName]resource.Quantity)
	resourceList[v1.ResourceName("memory")] = *resource.NewQuantity(1024*1000*1000, resource.DecimalSI)
	resourceList[v1.ResourceName("cpu")] = *resource.NewQuantity(10, resource.DecimalSI)
	node1 := &v1.Node{
		ObjectMeta: apis.ObjectMeta{
			Name:      host1,
			Namespace: "default",
			UID:       nodeUID1,
		},
		Status: v1.NodeStatus{
			Allocatable: resourceList,
		},
		Spec: v1.NodeSpec{
			Unschedulable: false,
		},
	}
	node2 := &v1.Node{
		ObjectMeta: apis.ObjectMeta{
			Name:      host2,
			Namespace: "default",
			UID:       nodeUID2,
		},
		Status: v1.NodeStatus{
			Allocatable: resourceList,
		},
		Spec: v1.NodeSpec{
			Unschedulable: false,
		},
	}

	cache.UpdateNode(node1)
	cache.UpdateNode(node2)

	podTemplate := &v1.Pod{
		TypeMeta: apis.TypeMeta{
			Kind:       "Pod",
			APIVersion: "v1",
		},
		ObjectMeta: apis.ObjectMeta{
			Namespace:   "default",
			Annotations: map[string]string{"state": "new"},
		},
		Spec: v1.PodSpec{},
	}

	pod1 := podTemplate.DeepCopy()
	pod1.Name = podName1
	pod1.UID = podUID1
	pod1.Spec.NodeName = node1.Name
	pod1.Spec.Volumes = []v1.Volume{
		{
			Name:         pvcName1,
			VolumeSource: v1.VolumeSource{PersistentVolumeClaim: &v1.PersistentVolumeClaimVolumeSource{ClaimName: pvcName1}},
		},
	}
	cache.UpdatePod(pod1)
	assert.Check(t, cache.IsPVCUsedByPods(framework.GetNamespacedName(pod1.Namespace, pvcName1)), "pvc1 is not in pvcRefCounts")

	// add a pod without assigned node can't update pvcRefCounts
	pod2 := podTemplate.DeepCopy()
	pod2.Name = podName2
	pod2.UID = podUID2
	pod2.Spec.Volumes = []v1.Volume{
		{
			Name:         pvcName2,
			VolumeSource: v1.VolumeSource{PersistentVolumeClaim: &v1.PersistentVolumeClaimVolumeSource{ClaimName: pvcName2}},
		},
	}
	cache.UpdatePod(pod2)
	assert.Check(t, !cache.IsPVCUsedByPods(framework.GetNamespacedName(pod2.Namespace, pvcName2)), "pvc2 is in pvcRefCounts")

	// assign a node to pod2
	pod2Copy := pod2.DeepCopy()
	pod2Copy.Spec.NodeName = node2.Name
	cache.UpdatePod(pod2Copy)
	assert.Check(t, cache.IsPVCUsedByPods(framework.GetNamespacedName(pod2.Namespace, pvcName2)), "pvc2 is not in pvcRefCounts")

	// remove pod1
	cache.RemovePod(pod1)
	assert.Check(t, !cache.IsPVCUsedByPods(framework.GetNamespacedName(pod1.Namespace, pvcName1)), "pvc1 is in pvcRefCounts")

	// remove node2
	cache.RemoveNode(node2)
	assert.Check(t, !cache.IsPVCUsedByPods(framework.GetNamespacedName(pod2.Namespace, pvcName2)), "pvc2 is in pvcRefCounts")
}

func TestOrphanPods(t *testing.T) {
	cache := NewSchedulerCache(client.NewMockedAPIProvider(false).GetAPIs())
	resourceList := make(map[v1.ResourceName]resource.Quantity)
	resourceList["memory"] = *resource.NewQuantity(1024*1000*1000, resource.DecimalSI)
	resourceList["cpu"] = *resource.NewQuantity(10, resource.DecimalSI)
	pod := &v1.Pod{
		TypeMeta: apis.TypeMeta{
			Kind:       "Pod",
			APIVersion: "v1",
		},
		ObjectMeta: apis.ObjectMeta{
			Namespace: "test",
			Name:      podName1,
			UID:       podUID1,
		},
		Spec: v1.PodSpec{
			NodeName: host1,
		},
		Status: v1.PodStatus{
			Phase: v1.PodRunning,
		},
	}
	node := &v1.Node{
		ObjectMeta: apis.ObjectMeta{
			Name:      host1,
			Namespace: "default",
			UID:       nodeUID1,
		},
		Status: v1.NodeStatus{
			Allocatable: resourceList,
		},
		Spec: v1.NodeSpec{
			Unschedulable: false,
		},
	}

	// missing pod should not be orphaned
	assert.Check(t, !cache.IsPodOrphaned(podUID1), "missing pod showing as orphaned")

	// pod referencing non-existent node should be orphaned
	cache.UpdatePod(pod)
	assert.Check(t, cache.IsPodOrphaned(podUID1), "pod on missing node not marked as orphaned")

	// once node is added, pod should no longer be orphaned
	cache.UpdateNode(node)
	assert.Check(t, !cache.IsPodOrphaned(podUID1), "pod on added node still marked as orphaned")
}

// this test verifies that removing the node an assumed pod is assumed on reverts the assignment
// instead of orphaning the pod: the bind never happened, so the pod must not be adopted, and
// recovered as an existing allocation, when the node comes back
func TestRemoveNodeWithAssumedPod(t *testing.T) {
	// ensure required K8s feature gates are enabled
	predicates.EnableOptionalKubernetesFeatureGates()

	cache := NewSchedulerCache(client.NewMockedAPIProvider(false).GetAPIs())
	node := newTestNode(host1, "default", nodeUID1)
	cache.UpdateNode(node)

	pod := newTestPod(podName1, podUID1)
	cache.UpdatePod(pod)

	assumedPod := pod.DeepCopy()
	assumedPod.Spec.NodeName = host1
	cache.AssumePod(assumedPod, true)
	assert.Check(t, cache.IsAssumedPod(podUID1), "pod is not assumed")

	// the node is removed before the bind completed: the assignment must be reverted
	_, orphans := cache.RemoveNode(node)
	assert.Equal(t, len(orphans), 0, "assumed pod is returned as an orphan")
	assert.Check(t, !cache.IsAssumedPod(podUID1), "pod is still assumed after the node was removed")
	assert.Check(t, !cache.IsPodOrphaned(podUID1), "pod is orphaned after the node was removed")
	assert.Equal(t, cache.GetPod(podUID1).Spec.NodeName, "", "pod is still assigned to the removed node")
	assert.Equal(t, len(cache.assignedPods), 0, "pod is still in the assigned pods")

	// the node comes back: the pod is pending, it must not be adopted onto the node
	_, adopted := cache.UpdateNode(node)
	assert.Equal(t, len(adopted), 0, "pod is adopted after the node was added back")
	assert.Equal(t, cache.GetPod(podUID1).Spec.NodeName, "", "pod is assigned to the node that came back")
	assert.Equal(t, len(cache.assignedPods), 0, "pod is in the assigned pods after the node came back")
	// nolint:staticcheck
	assert.Equal(t, len(cache.GetNode(host1).Pods), 0, "pod is added to the node that came back")

	nonHostScopedPodNode := newTestNode(host2, "default", nodeUID2)
	cache.UpdateNode(nonHostScopedPodNode)
	nonHostScopedPod := newTestPodWithAntiAffinity(podName1, host2, podUID1, v1.LabelTopologyRegion)
	cache.AssumePod(nonHostScopedPod, true)
	assert.Check(t, len(cache.GetNodesInfoPodsWithRequiredNonHostScopedAntiAffinity()) == 1, "wrong pod count after add of pod1")
	cache.RemoveNode(nonHostScopedPodNode)
	assert.Check(t, len(cache.GetNodesInfoPodsWithRequiredNonHostScopedAntiAffinity()) == 0, "wrong pod count after add of pod1")
}

// this test verifies that a pod which the cluster reports as assigned to a node is orphaned when
// that node is removed and is adopted again when the node comes back: that assignment is real
func TestRemoveNodeWithBoundPod(t *testing.T) {
	cache := NewSchedulerCache(client.NewMockedAPIProvider(false).GetAPIs())
	node := newTestNode(host1, "default", nodeUID1)
	cache.UpdateNode(node)

	pod := newTestPod(podName1, podUID1)
	pod.Spec.NodeName = host1
	pod.Status.Phase = v1.PodRunning
	cache.UpdatePod(pod)
	assert.Check(t, !cache.IsAssumedPod(podUID1), "running pod is assumed")

	_, orphans := cache.RemoveNode(node)
	assert.Equal(t, len(orphans), 1, "bound pod is not returned as an orphan")
	assert.Check(t, cache.IsPodOrphaned(podUID1), "bound pod is not orphaned after the node was removed")
	assert.Equal(t, cache.GetPod(podUID1).Spec.NodeName, host1, "bound pod lost its node assignment")

	// the node comes back: the pod is still on it and must be adopted
	_, adopted := cache.UpdateNode(node)
	assert.Equal(t, len(adopted), 1, "bound pod is not adopted after the node was added back")
	assert.Check(t, !cache.IsPodOrphaned(podUID1), "adopted pod is still an orphan")
	assert.Equal(t, cache.GetPod(podUID1).Spec.NodeName, host1, "adopted pod lost its node assignment")
	assert.Equal(t, cache.assignedPods[podUID1], host1, "adopted pod is not in the assigned pods")
	// nolint:staticcheck
	assert.Equal(t, len(cache.GetNode(host1).Pods), 1, "adopted pod is not added to the node")
}

func assertNodes(t *testing.T, got []fwk.NodeInfo, expected []fwk.NodeInfo) {
	assert.Equal(t, len(got), len(expected))
	matchedNodeCount := 0
	for _, expectedNode := range expected {
		for _, gotNodeInfo := range got {
			if expectedNode.Node().Name == gotNodeInfo.Node().Name {
				matchedNodeCount++
			}
		}
	}
	assert.Equal(t, len(expected), matchedNodeCount)
}

func TestStoreAndDeletePodVolumes(t *testing.T) {
	cache := NewSchedulerCache(client.NewMockedAPIProvider(false).GetAPIs())
	pod := &v1.Pod{ObjectMeta: apis.ObjectMeta{Name: "pod-1", UID: "uid-1"}}
	podVolumes := &volumebinding.PodVolumes{}
	cache.UpdatePod(pod)
	cache.StorePodVolumes(string(pod.UID), podVolumes)
	cache.RemovePod(pod)
	assert.Equal(t, cache.DeletePodVolumes(string(pod.UID)), podVolumes, "removing the pod should not drop the volumes")
	assert.Assert(t, cache.DeletePodVolumes(string(pod.UID)) == nil, "volumes should be deleted")
}

func TestPodResizeReportsWithOverhead(t *testing.T) {
	predicates.EnableOptionalKubernetesFeatureGates()
	cache := NewSchedulerCache(nil)
	cache.UpdateNode(newTestNode(host1, "default", nodeUID1))
	cpu := func(value string) v1.ResourceList {
		return v1.ResourceList{v1.ResourceCPU: resource.MustParse(value)}
	}
	pod := newTestPod(podName1, podUID1)
	pod.Spec.NodeName = host1
	pod.Spec.Containers = []v1.Container{{Name: "app", Resources: v1.ResourceRequirements{Requests: cpu("250m")}}}
	// Decimal quantities can share storage across shallow copies.
	budget := resource.MustParse("1")
	budget.ToDec()
	pod.Spec.Resources = &v1.ResourceRequirements{Requests: v1.ResourceList{v1.ResourceCPU: budget}}
	pod.Spec.Overhead = cpu("50m")
	pod.Status.AllocatedResources = cpu("1550m")
	check := func(p *v1.Pod, want int64) {
		t.Helper()
		before := p.DeepCopy()
		assert.Assert(t, cache.UpdatePod(p))
		node := cache.GetNode(host1)
		assert.Equal(t, node.Requested.MilliCPU, want)
		assert.DeepEqual(t, p, before)
		snapshot := node.SnapshotConcrete()
		assert.NilError(t, snapshot.RemovePod(cache.klogger, p))
		assert.Equal(t, snapshot.Requested.MilliCPU, int64(0))
	}
	// Allocation and application already include overhead.
	check(pod, 1550)
	check(pod, 1550)
	pod = pod.DeepCopy()
	pod.Status.Resources = &v1.ResourceRequirements{Requests: cpu("1300m")}
	check(pod, 1550)
	pod = pod.DeepCopy()
	pod.Status.AllocatedResources = cpu("1050m")
	check(pod, 1300)
	pod = pod.DeepCopy()
	pod.Status.Resources.Requests = cpu("1050m")
	check(pod, 1050)
}

func TestNodeRequestsAfterContainerResize(t *testing.T) {
	predicates.EnableOptionalKubernetesFeatureGates()
	requests := func(cpu, memory string) v1.ResourceList {
		return v1.ResourceList{v1.ResourceCPU: resource.MustParse(cpu), v1.ResourceMemory: resource.MustParse(memory)}
	}
	for _, tc := range []struct {
		version       string
		cpu, memoryMi int64
	}{
		{"v1.36.4+k3s1", 260, 116},
		{"v1.37.0+k3s1", 510, 132},
	} {
		t.Run(tc.version, func(t *testing.T) {
			cache := NewSchedulerCache(nil)
			node := newTestNode(host1, "default", nodeUID1)
			node.Status.NodeInfo.KubeletVersion = tc.version
			cache.UpdateNode(node)

			pod := newTestPod(podName1, podUID1)
			pod.Spec.NodeName = host1
			pod.Generation = 3
			pod.Spec.Containers = []v1.Container{{Name: "app", Resources: v1.ResourceRequirements{Requests: requests("10m", "100Mi")}}}
			pod.Status = v1.PodStatus{
				Phase: v1.PodRunning, ObservedGeneration: 3,
				AllocatedResources: requests("10m", "100Mi"),
				Resources:          &v1.ResourceRequirements{Requests: requests("10m", "200M")},
				ContainerStatuses: []v1.ContainerStatus{{
					Name: "app", AllocatedResources: requests("10m", "100Mi"),
					Resources: &v1.ResourceRequirements{Requests: requests("10m", "100Mi")},
				}},
			}
			assert.Assert(t, cache.UpdatePod(pod))
			assert.Check(t, cache.GetNode(host1).Requested.Memory == 100<<20)
			pod = pod.DeepCopy()
			pod.Spec.Overhead = requests("250m", "16Mi")
			pod.Status.AllocatedResources = requests("260m", "116Mi")
			pod.Status.Resources.Requests = requests("260m", "116Mi")
			before := pod.DeepCopy()
			assert.Assert(t, cache.UpdatePod(pod))
			assert.Equal(t, cache.GetNode(host1).Requested.MilliCPU, tc.cpu)
			assert.Equal(t, cache.GetNode(host1).Requested.Memory, tc.memoryMi<<20)
			assert.DeepEqual(t, pod, before)
			// With an explicit pod CPU request both kubelets use the pod report.
			budget := pod.DeepCopy()
			budget.Spec.Resources = &v1.ResourceRequirements{Requests: v1.ResourceList{v1.ResourceCPU: resource.MustParse("10m")}}
			assert.Assert(t, cache.UpdatePod(budget))
			assert.Check(t, cache.GetNode(host1).Requested.MilliCPU == 510)
			assert.Equal(t, cache.GetNode(host1).Requested.Memory, tc.memoryMi<<20)
			assert.Assert(t, cache.UpdatePod(pod))
			if tc.cpu == 260 {
				upgraded := node.DeepCopy()
				upgraded.Status.NodeInfo.KubeletVersion = "v1.37.0"
				cache.UpdateNode(upgraded)
				assert.Equal(t, cache.GetNode(host1).Requested.Memory, int64(132<<20))
				assert.Check(t, cache.GetNode(host1).Requested.MilliCPU == 510)
				cache.UpdateNode(node)
				assert.Check(t, cache.GetNode(host1).Requested.MilliCPU == 260)
			}
			cache.RemovePod(pod)
			assert.Equal(t, cache.GetNode(host1).Requested.MilliCPU, int64(0))
			assert.Equal(t, cache.GetNode(host1).Requested.Memory, int64(0))
		})
	}
}
