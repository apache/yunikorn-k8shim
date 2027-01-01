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

package cache

import (
	"fmt"
	"sync"
	"testing"
	"time"

	"gotest.tools/v3/assert"
	v1 "k8s.io/api/core/v1"
	apis "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	fwk "k8s.io/kube-scheduler/framework"
	"k8s.io/kubernetes/pkg/scheduler/framework"

	"github.com/apache/yunikorn-k8shim/pkg/cache/external"
	"github.com/apache/yunikorn-k8shim/pkg/client"
	"github.com/apache/yunikorn-k8shim/pkg/plugin/predicates"
	"github.com/apache/yunikorn-k8shim/pkg/plugin/support"
	"github.com/apache/yunikorn-scheduler-interface/lib/go/si"
)

type slowPredicateManager struct {
	preFilterFn        func(pod *v1.Pod, allocate bool)
	filterFn           func(pod *v1.Pod, node *framework.NodeInfo, cycleState *framework.CycleState, allocate bool)
	preemptionFilterFn func(pod *v1.Pod, node *framework.NodeInfo, cycleState *framework.CycleState, victims []*v1.Pod, startIndex int)
}

var _ predicates.PredicateManager = &slowPredicateManager{}

func (s *slowPredicateManager) PreFilter(pod *v1.Pod, allocate bool) (map[string]*si.Empty, *framework.CycleState, error) {
	if s.preFilterFn != nil {
		s.preFilterFn(pod, allocate)
	}
	return map[string]*si.Empty{}, framework.NewCycleState(), nil
}

func (s *slowPredicateManager) Filter(pod *v1.Pod, node *framework.NodeInfo, cycleState *framework.CycleState, allocate bool) error {
	if s.filterFn != nil {
		s.filterFn(pod, node, cycleState, allocate)
	}
	return nil
}

func (s *slowPredicateManager) PreemptionFilter(pod *v1.Pod, node *framework.NodeInfo, cycleState *framework.CycleState, victims []*v1.Pod, startIndex int) (int, map[string]int32) {
	if s.preemptionFilterFn != nil {
		s.preemptionFilterFn(pod, node, cycleState, victims, startIndex)
	}
	return 0, nil
}

func (s *slowPredicateManager) Reserve(_ *v1.Pod, _ *framework.CycleState, _ string) error {
	return nil
}

func (s *slowPredicateManager) PreBind(_ *v1.Pod, _ *framework.CycleState, _ string) error {
	return nil
}

func (s *slowPredicateManager) Unreserve(_ *v1.Pod, _ *framework.CycleState, _ string) {}

type predicateMutationTestCase struct {
	name      string
	mode      string // "prefilter", "filter", "preemption"
	predicate func(ctx *Context, pod *v1.Pod, victim *v1.Pod)
	mutation  func(ctx *Context, otherPod *v1.Pod, node *v1.Node)
}

func runPredicateMutationTestCase(t *testing.T, tc predicateMutationTestCase) {
	t.Helper()
	const pluginDelay = 1500 * time.Millisecond
	const maxAllowedBlock = 100 * time.Millisecond

	apiProvider := client.NewMockedAPIProvider(false)
	schedulerCache := external.NewSchedulerCache(apiProvider.GetAPIs())
	node := nodeForTest(fakeNodeName, "10G", "10")
	schedulerCache.UpdateNode(node)

	pod := newDRATestPod("pod-under-check", "uid-under-check")
	otherPod := newDRATestPod("other-pod", "uid-other")
	schedulerCache.UpdatePod(pod)
	schedulerCache.UpdatePod(otherPod)
	schedulerCache.StoreCycleState(pod, framework.NewCycleState())

	inPlugin := make(chan struct{})
	pm := &slowPredicateManager{}
	switch tc.mode {
	case "prefilter":
		pm.preFilterFn = func(_ *v1.Pod, _ bool) {
			close(inPlugin)
			time.Sleep(pluginDelay)
		}
	case "filter":
		pm.filterFn = func(_ *v1.Pod, _ *framework.NodeInfo, _ *framework.CycleState, _ bool) {
			close(inPlugin)
			time.Sleep(pluginDelay)
		}
	case "preemption":
		pm.preemptionFilterFn = func(_ *v1.Pod, _ *framework.NodeInfo, _ *framework.CycleState, _ []*v1.Pod, _ int) {
			close(inPlugin)
			time.Sleep(pluginDelay)
		}
	}

	ctx, _ := initContextWithMockedPredicateManager(apiProvider, pm, schedulerCache)
	defer ctx.Stop()

	predDone := make(chan struct{})
	go func() {
		defer close(predDone)
		tc.predicate(ctx, pod, otherPod)
	}()

	<-inPlugin

	start := time.Now()
	tc.mutation(ctx, otherPod, node)
	blockedDuration := time.Since(start)

	<-predDone

	t.Logf("[%s] pluginDelay=%v, mutation blockedDuration=%v", tc.name, pluginDelay, blockedDuration)
	assert.Assert(t, blockedDuration < maxAllowedBlock,
		"expected mutation not to block (< %v), got %v", maxAllowedBlock, blockedDuration)
}

// TestPredicateDoesNotBlockCacheMutations is the regression test for YUNIKORN-3626.
// It verifies that Context.PreFilter, Context.IsPodFitNode, and Context.IsPodFitNodeViaPreemption
// do not hold ctx.lock or schedulerCache read locks while executing predicate plugins,
// so concurrent UpdatePod and updateNode calls complete immediately without blocking.
func TestPredicateDoesNotBlockCacheMutations(t *testing.T) {
	tests := []predicateMutationTestCase{
		{
			name: "PreFilter_does_not_block_UpdatePod",
			mode: "prefilter",
			predicate: func(ctx *Context, pod *v1.Pod, _ *v1.Pod) {
				resp := ctx.PreFilter(string(pod.UID), true)
				assert.Assert(t, resp.Success)
			},
			mutation: func(ctx *Context, otherPod *v1.Pod, _ *v1.Node) {
				ctx.UpdatePod(otherPod, otherPod.DeepCopy())
			},
		},
		{
			name: "PreFilter_does_not_block_updateNode",
			mode: "prefilter",
			predicate: func(ctx *Context, pod *v1.Pod, _ *v1.Pod) {
				resp := ctx.PreFilter(string(pod.UID), true)
				assert.Assert(t, resp.Success)
			},
			mutation: func(ctx *Context, _ *v1.Pod, node *v1.Node) {
				ctx.updateNode(node, node.DeepCopy())
			},
		},
		{
			name: "IsPodFitNode_does_not_block_UpdatePod",
			mode: "filter",
			predicate: func(ctx *Context, pod *v1.Pod, _ *v1.Pod) {
				err := ctx.IsPodFitNode(string(pod.UID), fakeNodeName, true)
				assert.NilError(t, err)
			},
			mutation: func(ctx *Context, otherPod *v1.Pod, _ *v1.Node) {
				ctx.UpdatePod(otherPod, otherPod.DeepCopy())
			},
		},
		{
			name: "IsPodFitNode_does_not_block_updateNode",
			mode: "filter",
			predicate: func(ctx *Context, pod *v1.Pod, _ *v1.Pod) {
				err := ctx.IsPodFitNode(string(pod.UID), fakeNodeName, true)
				assert.NilError(t, err)
			},
			mutation: func(ctx *Context, _ *v1.Pod, node *v1.Node) {
				ctx.updateNode(node, node.DeepCopy())
			},
		},
		{
			name: "IsPodFitNodeViaPreemption_does_not_block_UpdatePod",
			mode: "preemption",
			predicate: func(ctx *Context, pod *v1.Pod, victim *v1.Pod) {
				resp := ctx.IsPodFitNodeViaPreemption(string(pod.UID), fakeNodeName, []string{string(victim.UID)}, 0)
				assert.Assert(t, resp.Success)
			},
			mutation: func(ctx *Context, otherPod *v1.Pod, _ *v1.Node) {
				ctx.UpdatePod(otherPod, otherPod.DeepCopy())
			},
		},
		{
			name: "IsPodFitNodeViaPreemption_does_not_block_updateNode",
			mode: "preemption",
			predicate: func(ctx *Context, pod *v1.Pod, victim *v1.Pod) {
				resp := ctx.IsPodFitNodeViaPreemption(string(pod.UID), fakeNodeName, []string{string(victim.UID)}, 0)
				assert.Assert(t, resp.Success)
			},
			mutation: func(ctx *Context, _ *v1.Pod, node *v1.Node) {
				ctx.updateNode(node, node.DeepCopy())
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			runPredicateMutationTestCase(t, tc)
		})
	}
}

// TestPreFilterPodRemovedDuringExecutionNoOrphanCycleState verifies that if a pod is removed
// from SchedulerCache while lock-free PreFilter is running, StoreCycleState does not leave an
// orphaned CycleState entry and PreFilter reports failure.
func TestPreFilterPodRemovedDuringExecutionNoOrphanCycleState(t *testing.T) {
	apiProvider := client.NewMockedAPIProvider(false)
	schedulerCache := external.NewSchedulerCache(apiProvider.GetAPIs())
	node := nodeForTest(fakeNodeName, "10G", "10")
	schedulerCache.UpdateNode(node)

	pod := newDRATestPod("pod-removed-mid-prefilter", "uid-removed-mid-prefilter")
	schedulerCache.UpdatePod(pod)

	inPlugin := make(chan struct{})
	releasePlugin := make(chan struct{})
	pm := &slowPredicateManager{
		preFilterFn: func(_ *v1.Pod, _ bool) {
			close(inPlugin)
			<-releasePlugin
		},
	}

	ctx, _ := initContextWithMockedPredicateManager(apiProvider, pm, schedulerCache)
	defer ctx.Stop()

	var resp *si.PreFilterPredicatesResponse
	done := make(chan struct{})
	go func() {
		defer close(done)
		resp = ctx.PreFilter(string(pod.UID), true)
	}()

	<-inPlugin
	schedulerCache.RemovePod(pod)
	close(releasePlugin)
	<-done

	assert.Assert(t, !resp.Success, "PreFilter should fail when pod was removed mid-execution")
	assert.Equal(t, ErrorPodNotFound.Error(), resp.ErrorMessage)
	assert.Assert(t, schedulerCache.GetCycleState(pod) == nil, "cycle state must not be leaked for a removed pod")
}

func makeConcurrentTestPod(idx int, nodeName string, withPVC bool) *v1.Pod {
	p := &v1.Pod{
		ObjectMeta: apis.ObjectMeta{
			Name:      fmt.Sprintf("pod-%d", idx),
			Namespace: "default",
			UID:       types.UID(fmt.Sprintf("uid-%d", idx)),
		},
		Spec: v1.PodSpec{
			NodeName: nodeName,
		},
	}
	if withPVC {
		p.Spec.Volumes = []v1.Volume{
			{
				Name: "vol",
				VolumeSource: v1.VolumeSource{
					PersistentVolumeClaim: &v1.PersistentVolumeClaimVolumeSource{
						ClaimName: fmt.Sprintf("pvc-%d", idx%4),
					},
				},
			},
		}
	}
	return p
}

func newSharedListerExercisingPredicateManager(t *testing.T, sharedLister fwk.SharedLister) *slowPredicateManager {
	t.Helper()
	return &slowPredicateManager{
		preFilterFn: func(_ *v1.Pod, _ bool) {
			list, err := sharedLister.NodeInfos().List()
			if err != nil {
				t.Errorf("NodeInfos().List() failed: %v", err)
				return
			}
			for _, ni := range list {
				_ = ni.Node().Name
				_ = len(ni.GetPods())
			}
			if _, err = sharedLister.NodeInfos().HavePodsWithAffinityList(); err != nil {
				t.Errorf("HavePodsWithAffinityList failed: %v", err)
			}
			if _, err = sharedLister.NodeInfos().HavePodsWithRequiredAntiAffinityList(); err != nil {
				t.Errorf("HavePodsWithRequiredAntiAffinityList failed: %v", err)
			}
			if _, err = sharedLister.NodeInfos().HavePodsWithRequiredNonHostScopedAntiAffinityList(); err != nil {
				t.Errorf("HavePodsWithRequiredNonHostScopedAntiAffinityList failed: %v", err)
			}
		},
		filterFn: func(_ *v1.Pod, node *framework.NodeInfo, _ *framework.CycleState, _ bool) {
			_ = node.Node().Name
			_ = len(node.GetPods())
			_ = sharedLister.StorageInfos().IsPVCUsedByPods("default/pvc-0")
			if _, err := sharedLister.NodeInfos().Get(node.Node().Name); err != nil {
				t.Errorf("NodeInfos().Get(%s) failed: %v", node.Node().Name, err)
			}
		},
		preemptionFilterFn: func(_ *v1.Pod, node *framework.NodeInfo, _ *framework.CycleState, _ []*v1.Pod, _ int) {
			cloned := node.Snapshot()
			_ = len(cloned.GetPods())
			_ = sharedLister.StorageInfos().IsPVCUsedByPods("default/pvc-1")
		},
	}
}

// TestConcurrentPredicatesAndCacheMutations stresses concurrent PreFilter, IsPodFitNode,
// IsPodFitNodeViaPreemption, SharedLister reads (including IsPVCUsedByPods), and cache
// mutations (UpdatePod, UpdateNode, RemovePod) to verify zero data races under -race.
func TestConcurrentPredicatesAndCacheMutations(t *testing.T) {
	apiProvider := client.NewMockedAPIProvider(false)
	schedulerCache := external.NewSchedulerCache(apiProvider.GetAPIs())
	sharedLister := support.NewSharedLister(schedulerCache)

	const numNodes = 16
	nodes := make([]*v1.Node, numNodes)
	for i := 0; i < numNodes; i++ {
		nodes[i] = nodeForTest(fmt.Sprintf("node-%d", i), "100G", "100")
		schedulerCache.UpdateNode(nodes[i])
	}

	// Seed a set of pods so PreFilter / Filter / PreemptionFilter have active targets.
	const numPods = 32
	pods := make([]*v1.Pod, numPods)
	for i := 0; i < numPods; i++ {
		pods[i] = makeConcurrentTestPod(i, nodes[i%numNodes].Name, i%2 == 0)
		schedulerCache.UpdatePod(pods[i])
	}

	pm := newSharedListerExercisingPredicateManager(t, sharedLister)
	ctx, _ := initContextWithMockedPredicateManager(apiProvider, pm, schedulerCache)
	defer ctx.Stop()

	// Initialize snapshot and cycle states
	for i := 0; i < numPods; i++ {
		ctx.PreFilter(string(pods[i].UID), true)
	}

	const iterations = 150
	var wg sync.WaitGroup

	// 2 goroutines running PreFilter
	for g := 0; g < 2; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := 0; i < iterations; i++ {
				p := pods[(i+id)%numPods]
				_ = ctx.PreFilter(string(p.UID), i%2 == 0)
			}
		}(g)
	}

	// 4 goroutines running IsPodFitNode and IsPodFitNodeViaPreemption (simulating parallel preemption fan-out)
	for g := 0; g < 4; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := 0; i < iterations; i++ {
				p := pods[(i+id)%numPods]
				n := nodes[(i+id)%numNodes].Name
				if err := ctx.IsPodFitNode(string(p.UID), n, true); err != nil {
					t.Errorf("IsPodFitNode failed: %v", err)
				}
				victim := pods[(i+id+1)%numPods]
				_ = ctx.IsPodFitNodeViaPreemption(string(p.UID), n, []string{string(victim.UID)}, 0)
			}
		}(g)
	}

	// 2 goroutines mutating pods (UpdatePod + RemovePod)
	for g := 0; g < 2; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := 0; i < iterations; i++ {
				idx := numPods + id*iterations + i
				p := makeConcurrentTestPod(idx, nodes[i%numNodes].Name, i%2 == 0)
				schedulerCache.UpdatePod(p)
				updated := p.DeepCopy()
				updated.Spec.NodeName = nodes[(i+1)%numNodes].Name
				schedulerCache.UpdatePod(updated)
				schedulerCache.RemovePod(updated)
			}
		}(g)
	}

	// 2 goroutines mutating nodes (UpdateNode) and reading IsPVCUsedByPods directly
	for g := 0; g < 2; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := 0; i < iterations; i++ {
				n := nodes[(i+id)%numNodes].DeepCopy()
				if n.Labels == nil {
					n.Labels = make(map[string]string)
				}
				n.Labels["iter"] = fmt.Sprintf("%d", i)
				schedulerCache.UpdateNode(n)
				_ = schedulerCache.IsPVCUsedByPods(fmt.Sprintf("default/pvc-%d", i%4))
			}
		}(g)
	}

	wg.Wait()
}

func BenchmarkContextPreFilterAndFilter(b *testing.B) {
	apiProvider := client.NewMockedAPIProvider(false)
	schedulerCache := external.NewSchedulerCache(apiProvider.GetAPIs())
	const numNodes = 100
	for i := 0; i < numNodes; i++ {
		schedulerCache.UpdateNode(nodeForTest(fmt.Sprintf("node-%d", i), "100G", "100"))
	}
	pod := newDRATestPod("bench-pod", "bench-uid")
	schedulerCache.UpdatePod(pod)
	pm := &slowPredicateManager{}
	ctx, _ := initContextWithMockedPredicateManager(apiProvider, pm, schedulerCache)
	defer ctx.Stop()

	ctx.PreFilter(string(pod.UID), true)

	b.Run("PreFilter_NoDirty", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			resp := ctx.PreFilter(string(pod.UID), true)
			if !resp.Success {
				b.Fatal("PreFilter failed")
			}
		}
	})

	b.Run("IsPodFitNode", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			if err := ctx.IsPodFitNode(string(pod.UID), "node-0", true); err != nil {
				b.Fatal(err)
			}
		}
	})
}
