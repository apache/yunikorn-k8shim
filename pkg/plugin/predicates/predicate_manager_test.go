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

package predicates

import (
	"context"
	"errors"
	"strconv"
	"strings"
	"testing"

	"go.uber.org/zap"
	"gotest.tools/v3/assert"
	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	runtime2 "k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/sets"
	"k8s.io/apiserver/pkg/util/feature"
	k8sEvents "k8s.io/client-go/tools/events"
	"k8s.io/component-base/featuregate"
	fwk "k8s.io/kube-scheduler/framework"
	v1helper "k8s.io/kubernetes/pkg/apis/core/v1/helper"
	"k8s.io/kubernetes/pkg/features"
	apiConfig "k8s.io/kubernetes/pkg/scheduler/apis/config"
	"k8s.io/kubernetes/pkg/scheduler/framework"
	"k8s.io/kubernetes/pkg/scheduler/framework/plugins"
	"k8s.io/kubernetes/pkg/scheduler/framework/plugins/interpodaffinity"
	"k8s.io/kubernetes/pkg/scheduler/framework/plugins/nodeaffinity"
	"k8s.io/kubernetes/pkg/scheduler/framework/plugins/nodename"
	"k8s.io/kubernetes/pkg/scheduler/framework/plugins/nodeports"
	"k8s.io/kubernetes/pkg/scheduler/framework/plugins/noderesources"
	"k8s.io/kubernetes/pkg/scheduler/framework/plugins/nodeunschedulable"
	"k8s.io/kubernetes/pkg/scheduler/framework/plugins/nodevolumelimits"
	"k8s.io/kubernetes/pkg/scheduler/framework/plugins/podtopologyspread"
	"k8s.io/kubernetes/pkg/scheduler/framework/runtime"
	"k8s.io/kubernetes/pkg/util/taints"

	"github.com/apache/yunikorn-k8shim/pkg/client"
	"github.com/apache/yunikorn-k8shim/pkg/common/events"
	"github.com/apache/yunikorn-k8shim/pkg/common/test"
	"github.com/apache/yunikorn-k8shim/pkg/log"
	"github.com/apache/yunikorn-k8shim/pkg/plugin/support"
)

var (
	extendedResourceA = v1.ResourceName("example.com/aaa")
	hugePageResourceA = v1helper.HugePageResourceName(resource.MustParse("2Mi"))
)

const (
	mockPreFilterPlugin = "mock-prefilter-plugin"
	mockFilterPlugin    = "mock-filter-plugin"
	mockReservePlugin   = "mock-reserve-plugin"
	mockPreBindPlugin   = "mock-pre-bind-plugin"
)

type preFilterInjectedResult struct {
	PreFilterResult *fwk.PreFilterResult `json:"preFilterResult,omitempty"`
	PreFilterStatus int                  `json:"preFilterStatus,omitempty"`
	PreFilterReason string               `json:"preFilterReason,omitempty"`
}

type filterInjectedResult struct {
	FilterStatus int    `json:"filterStatus,omitempty"`
	FilterReason string `json:"filterReason,omitempty"`
}

type reserveInjectedResult struct {
	ReserveStatus int    `json:"reserveStatus,omitempty"`
	ReserveReason string `json:"reserveReason,omitempty"`
}

type preBindInjectedResult struct {
	PreBindStatus int    `json:"preBindStatus,omitempty"`
	PreBindReason string `json:"preBindReason,omitempty"`
}

type MockPreFilterExtension struct {
	removePodStatus map[string]*fwk.Status
}

func (m *MockPreFilterExtension) AddPod(_ context.Context, _ fwk.CycleState, _ *v1.Pod, _ fwk.PodInfo, _ fwk.NodeInfo) *fwk.Status {
	return nil
}

func (m *MockPreFilterExtension) RemovePod(_ context.Context, _ fwk.CycleState, _ *v1.Pod, podInfo fwk.PodInfo, _ fwk.NodeInfo) *fwk.Status {
	if podInfo == nil || podInfo.GetPod() == nil {
		return nil
	}
	if status, ok := m.removePodStatus[string(podInfo.GetPod().UID)]; ok {
		return status
	}
	return fwk.NewStatus(fwk.Success)
}

// MockPreFilterPlugin implements PreFilter interface.
type MockPreFilterPlugin struct {
	name string
	inj  preFilterInjectedResult
	ext  fwk.PreFilterExtensions
}

func (pl *MockPreFilterPlugin) PreFilterExtensions() fwk.PreFilterExtensions {
	return pl.ext
}

func (pl *MockPreFilterPlugin) Name() string {
	return pl.name
}

func (pl *MockPreFilterPlugin) PreFilter(ctx context.Context, state fwk.CycleState, p *v1.Pod, nodes []fwk.NodeInfo) (*fwk.PreFilterResult, *fwk.Status) {
	return pl.inj.PreFilterResult, fwk.NewStatus(fwk.Code(pl.inj.PreFilterStatus), pl.inj.PreFilterReason)
}

// MockFilterPlugin implements Filter interface.
type MockFilterPlugin struct {
	name string
	inj  filterInjectedResult
}

func (pl *MockFilterPlugin) Filter(ctx context.Context, state fwk.CycleState, pod *v1.Pod, nodeInfo fwk.NodeInfo) *fwk.Status {
	return fwk.NewStatus(fwk.Code(pl.inj.FilterStatus), pl.inj.FilterReason)
}

func (pl *MockFilterPlugin) Name() string {
	return pl.name
}

type MockReserveStateData struct {
	counter  int
	nodeName string
}

func (d MockReserveStateData) Clone() fwk.StateData {
	return d
}

// MockReservePlugin implements Reserve interface
type MockReservePlugin struct {
	name string
	inj  reserveInjectedResult
}

func (pl MockReservePlugin) Name() string {
	return pl.name
}

func (pl MockReservePlugin) Reserve(ctx context.Context, state fwk.CycleState, pod *v1.Pod, nodeName string) *fwk.Status {
	state.Write("mock-reserve", &MockReserveStateData{counter: 1, nodeName: nodeName})
	return fwk.NewStatus(fwk.Code(pl.inj.ReserveStatus), pl.inj.ReserveReason)
}

func (pl MockReservePlugin) Unreserve(ctx context.Context, state fwk.CycleState, pod *v1.Pod, nodeName string) {
	state.Write("mock-reserve", &MockReserveStateData{counter: 0, nodeName: nodeName})
}

type MockPreBindPlugin struct {
	name string
	inj  preBindInjectedResult
}

func (pl MockPreBindPlugin) Name() string {
	return pl.name
}

func (pl MockPreBindPlugin) PreBindPreFlight(ctx context.Context, state fwk.CycleState, p *v1.Pod, nodeName string) (*fwk.PreBindPreFlightResult, *fwk.Status) {
	return nil, nil
}

func (pl MockPreBindPlugin) PreBind(ctx context.Context, state fwk.CycleState, p *v1.Pod, nodeName string) *fwk.Status {
	state.Write("mock-prebind", &MockReserveStateData{nodeName: nodeName})
	return fwk.NewStatus(fwk.Code(pl.inj.PreBindStatus), pl.inj.PreBindReason)
}

func TestPreemptionFilterWithVictims(t *testing.T) {
	ep := enabledPlugins(noderesources.Name)
	handle, _ := getFrameworkHandle()
	config, err := DefaultConfig()
	assert.NilError(t, err)
	predicateManager := newPredicateManagerInternal(handle, plugins.NewInTreeRegistry(), config, ep, ep, ep, ep, nil, nil)

	emptyNode := framework.NewNodeInfo()
	emptyNode.SetNode(&v1.Node{})

	pod := newResourcePod(framework.Resource{MilliCPU: 500, Memory: 5000000})
	pod.Name = "smallpod"
	pod.UID = "smallpod"
	node := framework.NewNodeInfo()
	node.SetNode(&v1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: "node0", UID: "node0"},
		Status: v1.NodeStatus{
			Capacity:    makeResources(1000, 100000000, 10, 0, 0, 0),
			Allocatable: makeResources(1000, 100000000, 10, 0, 0, 0),
		},
	})
	victims := []*v1.Pod{
		newResourcePod(framework.Resource{MilliCPU: 100, Memory: 1000000}),
		newResourcePod(framework.Resource{MilliCPU: 100, Memory: 1000000}),
		newResourcePod(framework.Resource{MilliCPU: 300, Memory: 3000000}),
		newResourcePod(framework.Resource{MilliCPU: 500, Memory: 5000000}),
	}
	victims[0].Name = "pod0"
	victims[1].Name = "pod1"
	victims[2].Name = "pod2"
	victims[3].Name = "pod3"
	victims[0].UID = "pod0"
	victims[1].UID = "pod1"
	victims[2].UID = "pod2"
	victims[3].UID = "pod3"
	node.AddPod(victims[0])
	node.AddPod(victims[1])
	node.AddPod(victims[2])
	node.AddPod(victims[3])

	// try again, but with too many resources requested
	largePod := newResourcePod(framework.Resource{MilliCPU: 1500, Memory: 15000000})
	largePod.Name = "largepod"
	largePod.UID = "largepod"

	tests := []struct {
		name                     string
		pod                      *v1.Pod
		node                     *framework.NodeInfo
		victims                  []*v1.Pod
		expectedIndex            int
		expectedFilterErrorCount int
	}{
		{"invalid pod and no victims", &v1.Pod{}, emptyNode, make([]*v1.Pod, 0), -1, 0},
		{"valid pod with available victims", pod, node, victims, 2, 0},
		{"valid pod with not suitable victims", largePod, node, victims, -1, 1},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, cycleState, err := predicateManager.PreFilter(tt.pod, true)
			assert.NilError(t, err)
			index, pluginErrors := predicateManager.PreemptionFilter(tt.pod, tt.node, cycleState, tt.victims, 1)
			assert.Equal(t, index, tt.expectedIndex, "wrong victim index")
			assert.Equal(t, len(pluginErrors), tt.expectedFilterErrorCount, "wrong number of victim error")
		})
	}
}

func TestPreemptionFilter_InterPodAntiAffinity(t *testing.T) {
	const defaultNS = "default"
	ep := enabledPlugins(interpodaffinity.Name)
	handle, lister := getFrameworkHandle()
	config, err := DefaultConfig()
	assert.NilError(t, err)
	predicateManager := newPredicateManagerInternal(handle, plugins.NewInTreeRegistry(), config, ep, ep, ep, ep, nil, nil)

	nodeName := "preemption-node"
	node := &v1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: nodeName, Labels: map[string]string{v1.LabelHostname: nodeName}},
	}
	victim := &v1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "victim", UID: "victim-pod-uid", Namespace: defaultNS, Labels: map[string]string{"app": "conflict"}},
		Spec:       v1.PodSpec{NodeName: nodeName},
	}
	resourceVictim := &v1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "resource-victim", UID: "resource-victim-uid", Namespace: defaultNS},
		Spec:       v1.PodSpec{NodeName: nodeName},
	}

	nodeInfo := framework.NewNodeInfo(victim, resourceVictim)
	nodeInfo.SetNode(node)
	lister.NodeLister().Set([]fwk.NodeInfo{nodeInfo})

	pod := &v1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "incoming",
			UID:       "incoming-pod-uid",
			Namespace: defaultNS,
		},
		Spec: v1.PodSpec{
			Affinity: &v1.Affinity{
				PodAntiAffinity: &v1.PodAntiAffinity{
					RequiredDuringSchedulingIgnoredDuringExecution: []v1.PodAffinityTerm{
						{
							LabelSelector: &metav1.LabelSelector{
								MatchExpressions: []metav1.LabelSelectorRequirement{
									{
										Key:      "app",
										Operator: metav1.LabelSelectorOpIn,
										Values:   []string{"conflict"},
									},
								},
							},
							TopologyKey: v1.LabelHostname,
						},
					},
				},
			},
		},
	}

	_, cycleState, err := predicateManager.PreFilter(pod, true)
	assert.NilError(t, err)

	// Direct Filter check should fail because victim exists on the node
	filterErr := predicateManager.Filter(pod, nodeInfo, cycleState, true)
	assert.Assert(t, filterErr != nil, "Filter should fail due to anti-affinity conflict")

	// PreemptionFilter should remove victim and succeed at index 0
	index, pluginErrors := predicateManager.PreemptionFilter(pod, nodeInfo, cycleState, []*v1.Pod{victim}, 0)
	assert.Equal(t, index, 0, "PreemptionFilter should succeed after removing the conflicting victim")
	assert.Equal(t, len(pluginErrors), 0, "wrong number of victim error")

	// Ensure caller's original cycleState was not corrupted / mutated
	originalFilterErr := predicateManager.Filter(pod, nodeInfo, cycleState, true)
	assert.Assert(t, originalFilterErr != nil, "Original cycleState should remain unmodified")

	// PreemptionFilter with startIndex > 0 (earlier resource victims removed)
	indexStartIndex, pluginErrors := predicateManager.PreemptionFilter(pod, nodeInfo, cycleState, []*v1.Pod{resourceVictim, victim}, 1)
	assert.Equal(t, indexStartIndex, 1, "PreemptionFilter should succeed with startIndex > 0")
	assert.Equal(t, len(pluginErrors), 0, "wrong number of victim error")

	// PreemptionFilter with nil victim (handling concurrent pod deletion in cache)
	indexNil, pluginErrors := predicateManager.PreemptionFilter(pod, nodeInfo, cycleState, []*v1.Pod{nil, victim}, 0)
	assert.Equal(t, indexNil, 1, "PreemptionFilter should skip nil victims safely")
	assert.Equal(t, len(pluginErrors), 0, "wrong number of victim error")

	// PreemptionFilter with non-existent victim (safely tolerated without crashing or aborting, succeeds once conflicting victim is removed)
	nonExistentVictim := &v1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "non-existent-victim", UID: "non-existent-victim-uid", Namespace: defaultNS},
	}
	indexNonExistent, pluginErrors := predicateManager.PreemptionFilter(pod, nodeInfo, cycleState, []*v1.Pod{nonExistentVictim, victim}, 0)
	assert.Equal(t, indexNonExistent, 1, "PreemptionFilter should tolerate non-existent victim and succeed at index 1")
	assert.Equal(t, len(pluginErrors), 0, "wrong number of victim error")

	// PreemptionFilter with only non-existent victim fails because conflicting victim remains on node
	indexUnresolved, pluginErrors := predicateManager.PreemptionFilter(pod, nodeInfo, cycleState, []*v1.Pod{nonExistentVictim}, 0)
	assert.Equal(t, indexUnresolved, -1, "PreemptionFilter should return -1 as conflicting victim is not removed")
	assert.Equal(t, len(pluginErrors), 1, "wrong number of victim error")

	// PreemptionFilter with malformed victim (NewPodInfo error aborts preemption safely)
	malformedVictim := &v1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "malformed-victim", UID: "malformed-victim-uid", Namespace: defaultNS},
		Spec: v1.PodSpec{
			NodeName: nodeName,
			Affinity: &v1.Affinity{
				PodAntiAffinity: &v1.PodAntiAffinity{
					RequiredDuringSchedulingIgnoredDuringExecution: []v1.PodAffinityTerm{
						{
							LabelSelector: &metav1.LabelSelector{
								MatchExpressions: []metav1.LabelSelectorRequirement{
									{Key: "app", Operator: "InvalidOperator"},
								},
							},
						},
					},
				},
			},
		},
	}
	nodeInfo.AddPod(malformedVictim)
	indexMalformed, pluginErrors := predicateManager.PreemptionFilter(pod, nodeInfo, cycleState, []*v1.Pod{malformedVictim, victim}, 0)
	assert.Equal(t, indexMalformed, -1, "PreemptionFilter should return -1 when victim NewPodInfo fails")
	assert.Equal(t, len(pluginErrors), 1, "wrong number of victim error")
}

func TestPreemptionFilter_PreFilterExtensions(t *testing.T) {
	tests := []struct {
		name            string
		preFilterStatus fwk.Code
		startIndex      int
		nodeVictims     []string
		wantIndex       int
	}{
		{
			name:            "skipped prefilter plugin is bypassed and succeeds",
			preFilterStatus: fwk.Skip,
			startIndex:      0,
			nodeVictims:     []string{"victim0", "victim1"},
			wantIndex:       0,
		},
		{
			name:            "failing extension at predicate loop aborts preemption",
			preFilterStatus: fwk.Success,
			startIndex:      0,
			nodeVictims:     []string{"victim0", "victim1"},
			wantIndex:       -1,
		},
		{
			name:            "failing extension before startIndex aborts preemption",
			preFilterStatus: fwk.Success,
			startIndex:      1,
			nodeVictims:     []string{"victim0", "victim1"},
			wantIndex:       -1,
		},
		{
			name:            "failing extension on non-existent victim is ignored when node.RemovePod fails",
			preFilterStatus: fwk.Success,
			startIndex:      1,
			nodeVictims:     []string{"victim1"},
			wantIndex:       1,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			pluginName := "mock-prefilter-ext-plugin"
			mockPreFilter := &MockPreFilterPlugin{
				name: pluginName,
				inj:  preFilterInjectedResult{PreFilterStatus: int(tt.preFilterStatus)},
				ext: &MockPreFilterExtension{
					removePodStatus: map[string]*fwk.Status{
						"victim0-uid": fwk.NewStatus(fwk.Error, "mock error in RemovePod"),
					},
				},
			}
			mockFilter := &MockFilterPlugin{
				name: "mock-filter",
				inj:  filterInjectedResult{FilterStatus: int(fwk.Success)},
			}

			r := make(runtime.Registry)
			err := r.Register(pluginName, func(_ context.Context, _ runtime2.Object, _ fwk.Handle) (fwk.Plugin, error) {
				return mockPreFilter, nil
			})
			assert.NilError(t, err)
			err = r.Register("mock-filter", func(_ context.Context, _ runtime2.Object, _ fwk.Handle) (fwk.Plugin, error) {
				return mockFilter, nil
			})
			assert.NilError(t, err)

			eps := []string{pluginName, "mock-filter"}
			config, err := prepareConfig(eps)
			assert.NilError(t, err)
			handle, _ := getFrameworkHandle()
			p := newPredicateManagerInternal(handle, r, config, nil, map[string]bool{pluginName: true}, nil, map[string]bool{"mock-filter": true}, nil, nil)

			pod := &v1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "pod", UID: "pod-uid"}}
			node := &v1.Node{ObjectMeta: metav1.ObjectMeta{Name: "node"}}
			nodeInfo := framework.NewNodeInfo()
			nodeInfo.SetNode(node)

			allVictims := map[string]*v1.Pod{
				"victim0": {ObjectMeta: metav1.ObjectMeta{Name: "victim0", UID: "victim0-uid"}},
				"victim1": {ObjectMeta: metav1.ObjectMeta{Name: "victim1", UID: "victim1-uid"}},
			}
			for _, name := range tt.nodeVictims {
				nodeInfo.AddPod(allVictims[name])
			}

			_, cycleState, err := p.PreFilter(pod, true)
			assert.NilError(t, err)
			if tt.preFilterStatus == fwk.Skip {
				assert.Assert(t, cycleState.GetSkipFilterPlugins().Has(pluginName), "plugin should be skipped")
			}

			idx, pluginErrors := p.PreemptionFilter(pod, nodeInfo, cycleState, []*v1.Pod{allVictims["victim0"], allVictims["victim1"]}, tt.startIndex)
			assert.Equal(t, idx, tt.wantIndex)
			if tt.wantIndex == -1 {
				assert.Equal(t, len(pluginErrors), 1, "wrong number of victim error")
			} else {
				assert.Equal(t, len(pluginErrors), 0, "wrong number of victim error")
			}
		})
	}
}

func TestPluginErrorEvent(t *testing.T) {
	long := strings.Repeat("x", 2000)
	// the cut after 1020 bytes of the note falls inside the é
	accented := strings.Repeat("x", 1019-len(`running "mock-filter" filter plugin: `)) + "é" + long
	tests := []struct {
		name      string
		preFilter preFilterInjectedResult
		filter    filterInjectedResult
		err       string
		event     string
	}{
		{name: "PreFilter error", preFilter: preFilterInjectedResult{PreFilterStatus: int(fwk.Error), PreFilterReason: "broken"},
			err: `PreFilter plugin "mock-prefilter" failed`, event: `Warning FailedScheduling running PreFilter plugin "mock-prefilter": broken`},
		{name: "Filter error", filter: filterInjectedResult{FilterStatus: int(fwk.Error), FilterReason: "broken"},
			err: `Filter plugin "mock-filter" failed`, event: `Warning FailedScheduling running "mock-filter" filter plugin: broken`},
		{name: "long message", filter: filterInjectedResult{FilterStatus: int(fwk.Error), FilterReason: long},
			err: `Filter plugin "mock-filter" failed`, event: "Warning FailedScheduling " + (`running "mock-filter" filter plugin: ` + long)[:1020] + " ..."},
		{name: "long message cut inside a character", filter: filterInjectedResult{FilterStatus: int(fwk.Error), FilterReason: accented},
			err: `Filter plugin "mock-filter" failed`, event: "Warning FailedScheduling " + (`running "mock-filter" filter plugin: ` + accented)[:1019] + " ..."},
		{name: "unschedulable", filter: filterInjectedResult{FilterStatus: int(fwk.Unschedulable), FilterReason: "full"}, err: "full"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			recorder := k8sEvents.NewFakeRecorder(10)
			events.SetRecorder(recorder)
			defer events.SetRecorder(events.NewMockedRecorder())
			r := make(runtime.Registry)
			assert.NilError(t, r.Register("mock-prefilter", func(_ context.Context, _ runtime2.Object, _ fwk.Handle) (fwk.Plugin, error) {
				return &MockPreFilterPlugin{name: "mock-prefilter", inj: tt.preFilter}, nil
			}))
			assert.NilError(t, r.Register("mock-filter", func(_ context.Context, _ runtime2.Object, _ fwk.Handle) (fwk.Plugin, error) {
				return &MockFilterPlugin{name: "mock-filter", inj: tt.filter}, nil
			}))
			config, err := prepareConfig([]string{"mock-prefilter", "mock-filter"})
			assert.NilError(t, err)
			handle, _ := getFrameworkHandle()
			p := newPredicateManagerInternal(handle, r, config, nil, map[string]bool{"mock-prefilter": true}, nil, map[string]bool{"mock-filter": true}, nil, nil)
			pod := &v1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "pod", UID: "pod-uid"}}
			nodeInfo := framework.NewNodeInfo()
			nodeInfo.SetNode(&v1.Node{ObjectMeta: metav1.ObjectMeta{Name: "node"}})

			// two scheduling attempts with two Filter calls each: one event per attempt
			var state *framework.CycleState
			for range 2 {
				_, next, err := p.PreFilter(pod, true)
				if err == nil {
					p.ReportFilterError(pod, state, next)
					state = next
					assert.Error(t, p.Filter(pod, nodeInfo, state, true), tt.err)
					err = p.Filter(pod, nodeInfo, state, true)
				}
				assert.Error(t, err, tt.err)
			}
			reportFilterErrors(p, pod, state)

			var got []string
			for len(recorder.Events) > 0 {
				got = append(got, <-recorder.Events)
			}
			var want []string
			if tt.event != "" {
				want = []string{tt.event, tt.event}
			}
			assert.DeepEqual(t, got, want)
		})
	}
}

// preemption checks each node with a clone of the cycle state
func TestPluginErrorEventInPreemption(t *testing.T) {
	recorder := k8sEvents.NewFakeRecorder(10)
	events.SetRecorder(recorder)
	defer events.SetRecorder(events.NewMockedRecorder())
	r := make(runtime.Registry)
	assert.NilError(t, r.Register("mock-filter", func(_ context.Context, _ runtime2.Object, _ fwk.Handle) (fwk.Plugin, error) {
		return &MockFilterPlugin{name: "mock-filter", inj: filterInjectedResult{FilterStatus: int(fwk.Error), FilterReason: "broken"}}, nil
	}))
	config, err := prepareConfig([]string{"mock-filter"})
	assert.NilError(t, err)
	handle, _ := getFrameworkHandle()
	p := newPredicateManagerInternal(handle, r, config, nil, nil, nil, map[string]bool{"mock-filter": true}, nil, nil)
	pod := &v1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "pod", UID: "pod-uid"}}
	victim := &v1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "victim", UID: "victim-uid"}}
	_, state, err := p.PreFilter(pod, true)
	assert.NilError(t, err)

	for _, name := range []string{"node-1", "node-2"} {
		nodeInfo := framework.NewNodeInfo(victim)
		nodeInfo.SetNode(&v1.Node{ObjectMeta: metav1.ObjectMeta{Name: name}})
		index, _ := p.PreemptionFilter(pod, nodeInfo, state, []*v1.Pod{victim}, 0)
		assert.Equal(t, index, -1)
	}
	reportFilterErrors(p, pod, state)
	assert.Equal(t, len(recorder.Events), 1, "one event per cycle state")
}

func TestNoPluginErrorEventWhenPreemptionFindsANode(t *testing.T) {
	recorder := k8sEvents.NewFakeRecorder(10)
	events.SetRecorder(recorder)
	defer events.SetRecorder(events.NewMockedRecorder())
	r := make(runtime.Registry)
	assert.NilError(t, r.Register("mock-filter", func(_ context.Context, _ runtime2.Object, _ fwk.Handle) (fwk.Plugin, error) {
		return brokenNodeFilterPlugin{}, nil
	}))
	config, err := prepareConfig([]string{"mock-filter"})
	assert.NilError(t, err)
	handle, _ := getFrameworkHandle()
	p := newPredicateManagerInternal(handle, r, config, nil, nil, nil, map[string]bool{"mock-filter": true}, nil, nil)
	pod := &v1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "pod", UID: "pod-uid"}}
	victim := &v1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "victim", UID: "victim-uid"}}
	_, state, err := p.PreFilter(pod, true)
	assert.NilError(t, err)

	for _, tt := range []struct {
		node  string
		index int
	}{{"broken-1", -1}, {"node-2", 0}} {
		nodeInfo := framework.NewNodeInfo(victim)
		nodeInfo.SetNode(&v1.Node{ObjectMeta: metav1.ObjectMeta{Name: tt.node}})
		index, _ := p.PreemptionFilter(pod, nodeInfo, state, []*v1.Pod{victim}, 0)
		assert.Equal(t, index, tt.index)
	}
	reportFilterErrors(p, pod, state)
	assert.Equal(t, len(recorder.Events), 0, "preemption found a node")
}

// reportFilterErrors makes the two later calls that put the Filter error of state in the pod events.
func reportFilterErrors(p PredicateManager, pod *v1.Pod, state *framework.CycleState) {
	for range 2 {
		next := framework.NewCycleState()
		next.Write(pluginErrorKey, &pluginErrorState{})
		p.ReportFilterError(pod, state, next)
		state = next
	}
}

// brokenNodeFilterPlugin fails to run on the nodes whose names start with "broken".
type brokenNodeFilterPlugin struct{}

func (brokenNodeFilterPlugin) Name() string { return "mock-filter" }

func (brokenNodeFilterPlugin) Filter(_ context.Context, _ fwk.CycleState, _ *v1.Pod, nodeInfo fwk.NodeInfo) *fwk.Status {
	if name := nodeInfo.Node().Name; strings.HasPrefix(name, "broken") {
		return fwk.NewStatus(fwk.Error, "cannot check "+name)
	}
	return nil
}

// The core tries other nodes after a Filter error, for a pod with a reservation only after another PreFilter.
func TestFilterErrorEventWaitsForTheOtherNodes(t *testing.T) {
	const event = `Warning FailedScheduling running "mock-filter" filter plugin: cannot check broken-1`
	type attempt struct {
		reservation bool     // a reservation check
		nodes       []string // checked after one PreFilter
	}
	tests := []struct {
		name     string
		attempts []attempt
		events   []string
	}{
		{name: "a later node fits", attempts: []attempt{{nodes: []string{"broken-1", "node-2"}}}},
		{name: "an earlier node fits", attempts: []attempt{{nodes: []string{"node-1", "broken-2"}}}},
		{name: "a node fits after another PreFilter", attempts: []attempt{{nodes: []string{"broken-1"}}, {nodes: []string{"node-2"}}}},
		{name: "no node fits", attempts: []attempt{{nodes: []string{"broken-1", "broken-2"}}}, events: []string{event}},
		{name: "no node fits after another PreFilter", attempts: []attempt{{nodes: []string{"broken-1"}}, {nodes: []string{}}},
			events: []string{event}},
		{name: "a reservation check passes", attempts: []attempt{{nodes: []string{"broken-1"}}, {reservation: true, nodes: []string{"node-2"}}},
			events: []string{event}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			recorder := k8sEvents.NewFakeRecorder(10)
			events.SetRecorder(recorder)
			defer events.SetRecorder(events.NewMockedRecorder())
			r := make(runtime.Registry)
			assert.NilError(t, r.Register("mock-filter", func(_ context.Context, _ runtime2.Object, _ fwk.Handle) (fwk.Plugin, error) {
				return brokenNodeFilterPlugin{}, nil
			}))
			config, err := prepareConfig([]string{"mock-filter"})
			assert.NilError(t, err)
			handle, _ := getFrameworkHandle()
			p := newPredicateManagerInternal(handle, r, config, nil, nil, nil, map[string]bool{"mock-filter": true}, nil, nil)
			pod := &v1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "pod", UID: "pod-uid"}}

			var state *framework.CycleState
			preFilter := func(allocate bool) {
				_, next, preFilterErr := p.PreFilter(pod, allocate)
				assert.NilError(t, preFilterErr)
				p.ReportFilterError(pod, state, next)
				state = next
			}
			for _, a := range tt.attempts {
				preFilter(!a.reservation)
				for _, name := range a.nodes {
					nodeInfo := framework.NewNodeInfo()
					nodeInfo.SetNode(&v1.Node{ObjectMeta: metav1.ObjectMeta{Name: name}})
					fits := a.reservation || !strings.HasPrefix(name, "broken")
					assert.Equal(t, p.Filter(pod, nodeInfo, state, !a.reservation) == nil, fits, name)
				}
			}
			assert.Equal(t, len(recorder.Events), 0, "the pod has not been tried twice again")

			preFilter(true)
			preFilter(true)
			var got []string
			for len(recorder.Events) > 0 {
				got = append(got, <-recorder.Events)
			}
			assert.DeepEqual(t, got, tt.events)
		})
	}
}

func TestPodFitsHost(t *testing.T) {
	ep := enabledPlugins(nodename.Name)
	handle, _ := getFrameworkHandle()
	config, err := DefaultConfig()
	assert.NilError(t, err)
	predicateManager := newPredicateManagerInternal(handle, plugins.NewInTreeRegistry(), config, ep, ep, ep, ep, nil, nil)
	tests := []struct {
		pod  *v1.Pod
		node *v1.Node
		fits bool
		name string
	}{
		{
			pod:  &v1.Pod{},
			node: &v1.Node{},
			fits: true,
			name: "no host specified",
		},
		{
			pod: &v1.Pod{
				Spec: v1.PodSpec{
					NodeName: "foo",
				},
			},
			node: &v1.Node{
				ObjectMeta: metav1.ObjectMeta{
					Name: "foo",
				},
			},
			fits: true,
			name: "host matches",
		},
		{
			pod: &v1.Pod{
				Spec: v1.PodSpec{
					NodeName: "bar",
				},
			},
			node: &v1.Node{
				ObjectMeta: metav1.ObjectMeta{
					Name: "foo",
				},
			},
			fits: false,
			name: "host doesn't match",
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			nodeInfo := framework.NewNodeInfo()
			nodeInfo.SetNode(test.node)
			err := predicateManager.Filter(test.pod, nodeInfo, framework.NewCycleState(), true)
			if (err == nil) != test.fits {
				t.Errorf("%s expected fit state '%t' did not match real state and err = %v", test.name, test.fits, err)
			}
		})
	}
}

func newPod(host string, hostPortInfos ...string) *v1.Pod {
	var networkPorts []v1.ContainerPort
	for _, portInfo := range hostPortInfos {
		split := strings.Split(portInfo, "/")
		//nolint:errcheck
		hostPort, _ := strconv.ParseInt(split[2], 10, 32)

		networkPorts = append(networkPorts, v1.ContainerPort{
			HostIP:   split[1],
			HostPort: int32(hostPort),
			Protocol: v1.Protocol(split[0]),
		})
	}
	return &v1.Pod{
		Spec: v1.PodSpec{
			NodeName: host,
			Containers: []v1.Container{
				{
					Ports: networkPorts,
				},
			},
		},
	}
}

func TestPodFitsHostPorts(t *testing.T) {
	ep := enabledPlugins(nodeports.Name)
	handle, _ := getFrameworkHandle()
	config, err := DefaultConfig()
	assert.NilError(t, err)
	predicateManager := newPredicateManagerInternal(handle, plugins.NewInTreeRegistry(), config, ep, ep, ep, ep, nil, nil)

	tests := []struct {
		pod      *v1.Pod
		nodeInfo *framework.NodeInfo
		fits     bool
		name     string
	}{
		{
			pod:      &v1.Pod{},
			nodeInfo: framework.NewNodeInfo(),
			fits:     true,
			name:     "nothing running",
		},
		{
			pod: newPod("m1", "UDP/127.0.0.1/8080"),
			nodeInfo: framework.NewNodeInfo(
				newPod("m1", "UDP/127.0.0.1/9090")),
			fits: true,
			name: "other port",
		},
		{
			pod: newPod("m1", "UDP/127.0.0.1/8080"),
			nodeInfo: framework.NewNodeInfo(
				newPod("m1", "UDP/127.0.0.1/8080")),
			fits: false,
			name: "same udp port",
		},
		{
			pod: newPod("m1", "TCP/127.0.0.1/8080"),
			nodeInfo: framework.NewNodeInfo(
				newPod("m1", "TCP/127.0.0.1/8080")),
			fits: false,
			name: "same tcp port",
		},
		{
			pod: newPod("m1", "TCP/127.0.0.1/8080"),
			nodeInfo: framework.NewNodeInfo(
				newPod("m1", "TCP/127.0.0.2/8080")),
			fits: true,
			name: "different host ip",
		},
		{
			pod: newPod("m1", "UDP/127.0.0.1/8080"),
			nodeInfo: framework.NewNodeInfo(
				newPod("m1", "TCP/127.0.0.1/8080")),
			fits: true,
			name: "different protocol",
		},
		{
			pod: newPod("m1", "UDP/127.0.0.1/8000", "UDP/127.0.0.1/8080"),
			nodeInfo: framework.NewNodeInfo(
				newPod("m1", "UDP/127.0.0.1/8080")),
			fits: false,
			name: "second udp port conflict",
		},
		{
			pod: newPod("m1", "TCP/127.0.0.1/8001", "UDP/127.0.0.1/8080"),
			nodeInfo: framework.NewNodeInfo(
				newPod("m1", "TCP/127.0.0.1/8001", "UDP/127.0.0.1/8081")),
			fits: false,
			name: "first tcp port conflict",
		},
		{
			pod: newPod("m1", "TCP/0.0.0.0/8001"),
			nodeInfo: framework.NewNodeInfo(
				newPod("m1", "TCP/127.0.0.1/8001")),
			fits: false,
			name: "first tcp port conflict due to 0.0.0.0 hostIP",
		},
		{
			pod: newPod("m1", "TCP/10.0.10.10/8001", "TCP/0.0.0.0/8001"),
			nodeInfo: framework.NewNodeInfo(
				newPod("m1", "TCP/127.0.0.1/8001")),
			fits: false,
			name: "TCP hostPort conflict due to 0.0.0.0 hostIP",
		},
		{
			pod: newPod("m1", "TCP/127.0.0.1/8001"),
			nodeInfo: framework.NewNodeInfo(
				newPod("m1", "TCP/0.0.0.0/8001")),
			fits: false,
			name: "second tcp port conflict to 0.0.0.0 hostIP",
		},
		{
			pod: newPod("m1", "UDP/127.0.0.1/8001"),
			nodeInfo: framework.NewNodeInfo(
				newPod("m1", "TCP/0.0.0.0/8001")),
			fits: true,
			name: "second different protocol",
		},
		{
			pod: newPod("m1", "UDP/127.0.0.1/8001"),
			nodeInfo: framework.NewNodeInfo(
				newPod("m1", "TCP/0.0.0.0/8001", "UDP/0.0.0.0/8001")),
			fits: false,
			name: "UDP hostPort conflict due to 0.0.0.0 hostIP",
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			_, cycleState, err := predicateManager.PreFilter(test.pod, true)
			assert.NilError(t, err)
			assert.Assert(t, cycleState != nil)
			pluginErr := predicateManager.Filter(test.pod, test.nodeInfo, cycleState, true)
			if (pluginErr == nil) != test.fits {
				t.Errorf("%s expected fit state '%t' did not match real state and err = %v", test.name, test.fits, pluginErr)
			}
		})
	}
}

//nolint:funlen
func TestPodFitsSelector(t *testing.T) {
	ep := enabledPlugins(nodeports.Name, nodeaffinity.Name)
	handle, _ := getFrameworkHandle()
	config, err := DefaultConfig()
	assert.NilError(t, err)
	predicateManager := newPredicateManagerInternal(handle, plugins.NewInTreeRegistry(), config, ep, ep, ep, ep, nil, nil)

	tests := []struct {
		pod      *v1.Pod
		labels   map[string]string
		nodeName string
		fits     bool
		name     string
	}{
		{
			pod:  &v1.Pod{},
			fits: true,
			name: "no selector",
		},
		{
			pod: &v1.Pod{
				Spec: v1.PodSpec{
					NodeSelector: map[string]string{
						"foo": "bar",
					},
				},
			},
			fits: false,
			name: "missing labels",
		},
		{
			pod: &v1.Pod{
				Spec: v1.PodSpec{
					NodeSelector: map[string]string{
						"foo": "bar",
					},
				},
			},
			labels: map[string]string{
				"foo": "bar",
			},
			fits: true,
			name: "same labels",
		},
		{
			pod: &v1.Pod{
				Spec: v1.PodSpec{
					NodeSelector: map[string]string{
						"foo": "bar",
					},
				},
			},
			labels: map[string]string{
				"foo": "bar",
				"baz": "blah",
			},
			fits: true,
			name: "node labels are superset",
		},
		{
			pod: &v1.Pod{
				Spec: v1.PodSpec{
					NodeSelector: map[string]string{
						"foo": "bar",
						"baz": "blah",
					},
				},
			},
			labels: map[string]string{
				"foo": "bar",
			},
			fits: false,
			name: "node labels are subset",
		},
		{
			pod: &v1.Pod{
				Spec: v1.PodSpec{
					Affinity: &v1.Affinity{
						NodeAffinity: &v1.NodeAffinity{
							RequiredDuringSchedulingIgnoredDuringExecution: &v1.NodeSelector{
								NodeSelectorTerms: []v1.NodeSelectorTerm{
									{
										MatchExpressions: []v1.NodeSelectorRequirement{
											{
												Key:      "foo",
												Operator: v1.NodeSelectorOpIn,
												Values:   []string{"bar", "value2"},
											},
										},
									},
								},
							},
						},
					},
				},
			},
			labels: map[string]string{
				"foo": "bar",
			},
			fits: true,
			name: "Pod with matchExpressions using In operator that matches the existing node",
		},
		{
			pod: &v1.Pod{
				Spec: v1.PodSpec{
					Affinity: &v1.Affinity{
						NodeAffinity: &v1.NodeAffinity{
							RequiredDuringSchedulingIgnoredDuringExecution: &v1.NodeSelector{
								NodeSelectorTerms: []v1.NodeSelectorTerm{
									{
										MatchExpressions: []v1.NodeSelectorRequirement{
											{
												Key:      "kernel-version",
												Operator: v1.NodeSelectorOpGt,
												Values:   []string{"0204"},
											},
										},
									},
								},
							},
						},
					},
				},
			},
			labels: map[string]string{
				// We use two digit to denote major version and two digit for minor version.
				"kernel-version": "0206",
			},
			fits: true,
			name: "Pod with matchExpressions using Gt operator that matches the existing node",
		},
		{
			pod: &v1.Pod{
				Spec: v1.PodSpec{
					Affinity: &v1.Affinity{
						NodeAffinity: &v1.NodeAffinity{
							RequiredDuringSchedulingIgnoredDuringExecution: &v1.NodeSelector{
								NodeSelectorTerms: []v1.NodeSelectorTerm{
									{
										MatchExpressions: []v1.NodeSelectorRequirement{
											{
												Key:      "mem-type",
												Operator: v1.NodeSelectorOpNotIn,
												Values:   []string{"DDR", "DDR2"},
											},
										},
									},
								},
							},
						},
					},
				},
			},
			labels: map[string]string{
				"mem-type": "DDR3",
			},
			fits: true,
			name: "Pod with matchExpressions using NotIn operator that matches the existing node",
		},
		{
			pod: &v1.Pod{
				Spec: v1.PodSpec{
					Affinity: &v1.Affinity{
						NodeAffinity: &v1.NodeAffinity{
							RequiredDuringSchedulingIgnoredDuringExecution: &v1.NodeSelector{
								NodeSelectorTerms: []v1.NodeSelectorTerm{
									{
										MatchExpressions: []v1.NodeSelectorRequirement{
											{
												Key:      "GPU",
												Operator: v1.NodeSelectorOpExists,
											},
										},
									},
								},
							},
						},
					},
				},
			},
			labels: map[string]string{
				"GPU": "NVIDIA-GRID-K1",
			},
			fits: true,
			name: "Pod with matchExpressions using Exists operator that matches the existing node",
		},
		{
			pod: &v1.Pod{
				Spec: v1.PodSpec{
					Affinity: &v1.Affinity{
						NodeAffinity: &v1.NodeAffinity{
							RequiredDuringSchedulingIgnoredDuringExecution: &v1.NodeSelector{
								NodeSelectorTerms: []v1.NodeSelectorTerm{
									{
										MatchExpressions: []v1.NodeSelectorRequirement{
											{
												Key:      "foo",
												Operator: v1.NodeSelectorOpIn,
												Values:   []string{"value1", "value2"},
											},
										},
									},
								},
							},
						},
					},
				},
			},
			labels: map[string]string{
				"foo": "bar",
			},
			fits: false,
			name: "Pod with affinity that don't match node's labels won't schedule onto the node",
		},
		{
			pod: &v1.Pod{
				Spec: v1.PodSpec{
					Affinity: &v1.Affinity{
						NodeAffinity: &v1.NodeAffinity{
							RequiredDuringSchedulingIgnoredDuringExecution: &v1.NodeSelector{
								NodeSelectorTerms: nil,
							},
						},
					},
				},
			},
			labels: map[string]string{
				"foo": "bar",
			},
			fits: false,
			name: "Pod with a nil []NodeSelectorTerm in affinity, can't match the node's labels and won't schedule onto the node",
		},
		{
			pod: &v1.Pod{
				Spec: v1.PodSpec{
					Affinity: &v1.Affinity{
						NodeAffinity: &v1.NodeAffinity{
							RequiredDuringSchedulingIgnoredDuringExecution: &v1.NodeSelector{
								NodeSelectorTerms: []v1.NodeSelectorTerm{},
							},
						},
					},
				},
			},
			labels: map[string]string{
				"foo": "bar",
			},
			fits: false,
			name: "Pod with an empty []NodeSelectorTerm in affinity, can't match the node's labels and won't schedule onto the node",
		},
		{
			pod: &v1.Pod{
				Spec: v1.PodSpec{
					Affinity: &v1.Affinity{
						NodeAffinity: &v1.NodeAffinity{
							RequiredDuringSchedulingIgnoredDuringExecution: &v1.NodeSelector{
								NodeSelectorTerms: []v1.NodeSelectorTerm{
									{
										MatchExpressions: []v1.NodeSelectorRequirement{},
									},
								},
							},
						},
					},
				},
			},
			labels: map[string]string{
				"foo": "bar",
			},
			fits: false,
			name: "Pod with empty MatchExpressions is not a valid value will match no objects and won't schedule onto the node",
		},
		{
			pod: &v1.Pod{},
			labels: map[string]string{
				"foo": "bar",
			},
			fits: true,
			name: "Pod with no Affinity will schedule onto a node",
		},
		{
			pod: &v1.Pod{
				Spec: v1.PodSpec{
					Affinity: &v1.Affinity{
						NodeAffinity: &v1.NodeAffinity{
							RequiredDuringSchedulingIgnoredDuringExecution: nil,
						},
					},
				},
			},
			labels: map[string]string{
				"foo": "bar",
			},
			fits: true,
			name: "Pod with Affinity but nil NodeSelector will schedule onto a node",
		},
		{
			pod: &v1.Pod{
				Spec: v1.PodSpec{
					Affinity: &v1.Affinity{
						NodeAffinity: &v1.NodeAffinity{
							RequiredDuringSchedulingIgnoredDuringExecution: &v1.NodeSelector{
								NodeSelectorTerms: []v1.NodeSelectorTerm{
									{
										MatchExpressions: []v1.NodeSelectorRequirement{
											{
												Key:      "GPU",
												Operator: v1.NodeSelectorOpExists,
											}, {
												Key:      "GPU",
												Operator: v1.NodeSelectorOpNotIn,
												Values:   []string{"AMD", "INTER"},
											},
										},
									},
								},
							},
						},
					},
				},
			},
			labels: map[string]string{
				"GPU": "NVIDIA-GRID-K1",
			},
			fits: true,
			name: "Pod with multiple matchExpressions ANDed that matches the existing node",
		},
		{
			pod: &v1.Pod{
				Spec: v1.PodSpec{
					Affinity: &v1.Affinity{
						NodeAffinity: &v1.NodeAffinity{
							RequiredDuringSchedulingIgnoredDuringExecution: &v1.NodeSelector{
								NodeSelectorTerms: []v1.NodeSelectorTerm{
									{
										MatchExpressions: []v1.NodeSelectorRequirement{
											{
												Key:      "GPU",
												Operator: v1.NodeSelectorOpExists,
											}, {
												Key:      "GPU",
												Operator: v1.NodeSelectorOpIn,
												Values:   []string{"AMD", "INTER"},
											},
										},
									},
								},
							},
						},
					},
				},
			},
			labels: map[string]string{
				"GPU": "NVIDIA-GRID-K1",
			},
			fits: false,
			name: "Pod with multiple matchExpressions ANDed that doesn't match the existing node",
		},
		{
			pod: &v1.Pod{
				Spec: v1.PodSpec{
					Affinity: &v1.Affinity{
						NodeAffinity: &v1.NodeAffinity{
							RequiredDuringSchedulingIgnoredDuringExecution: &v1.NodeSelector{
								NodeSelectorTerms: []v1.NodeSelectorTerm{
									{
										MatchExpressions: []v1.NodeSelectorRequirement{
											{
												Key:      "foo",
												Operator: v1.NodeSelectorOpIn,
												Values:   []string{"bar", "value2"},
											},
										},
									},
									{
										MatchExpressions: []v1.NodeSelectorRequirement{
											{
												Key:      "diffkey",
												Operator: v1.NodeSelectorOpIn,
												Values:   []string{"wrong", "value2"},
											},
										},
									},
								},
							},
						},
					},
				},
			},
			labels: map[string]string{
				"foo": "bar",
			},
			fits: true,
			name: "Pod with multiple NodeSelectorTerms ORed in affinity, matches the node's labels and will schedule onto the node",
		},
		{
			pod: &v1.Pod{
				Spec: v1.PodSpec{
					NodeSelector: map[string]string{
						"foo": "bar",
					},
					Affinity: &v1.Affinity{
						NodeAffinity: &v1.NodeAffinity{
							RequiredDuringSchedulingIgnoredDuringExecution: &v1.NodeSelector{
								NodeSelectorTerms: []v1.NodeSelectorTerm{
									{
										MatchExpressions: []v1.NodeSelectorRequirement{
											{
												Key:      "foo",
												Operator: v1.NodeSelectorOpExists,
											},
										},
									},
								},
							},
						},
					},
				},
			},
			labels: map[string]string{
				"foo": "bar",
			},
			fits: true,
			name: "Pod with an Affinity and a PodSpec.NodeSelector(the old thing that we are deprecating) " +
				"both are satisfied, will schedule onto the node",
		},
		{
			pod: &v1.Pod{
				Spec: v1.PodSpec{
					NodeSelector: map[string]string{
						"foo": "bar",
					},
					Affinity: &v1.Affinity{
						NodeAffinity: &v1.NodeAffinity{
							RequiredDuringSchedulingIgnoredDuringExecution: &v1.NodeSelector{
								NodeSelectorTerms: []v1.NodeSelectorTerm{
									{
										MatchExpressions: []v1.NodeSelectorRequirement{
											{
												Key:      "foo",
												Operator: v1.NodeSelectorOpExists,
											},
										},
									},
								},
							},
						},
					},
				},
			},
			labels: map[string]string{
				"foo": "barrrrrr",
			},
			fits: false,
			name: "Pod with an Affinity matches node's labels but the PodSpec.NodeSelector(the old thing that we are deprecating) " +
				"is not satisfied, won't schedule onto the node",
		},
		{
			pod: &v1.Pod{
				Spec: v1.PodSpec{
					Affinity: &v1.Affinity{
						NodeAffinity: &v1.NodeAffinity{
							RequiredDuringSchedulingIgnoredDuringExecution: &v1.NodeSelector{
								NodeSelectorTerms: []v1.NodeSelectorTerm{
									{
										MatchExpressions: []v1.NodeSelectorRequirement{
											{
												Key:      "foo",
												Operator: v1.NodeSelectorOpNotIn,
												Values:   []string{"invalid value: ___@#$%^"},
											},
										},
									},
								},
							},
						},
					},
				},
			},
			labels: map[string]string{
				"foo": "bar",
			},
			fits: false,
			name: "Pod with an invalid value in Affinity term won't be scheduled onto the node",
		},
		{
			pod: &v1.Pod{
				Spec: v1.PodSpec{
					Affinity: &v1.Affinity{
						NodeAffinity: &v1.NodeAffinity{
							RequiredDuringSchedulingIgnoredDuringExecution: &v1.NodeSelector{
								NodeSelectorTerms: []v1.NodeSelectorTerm{
									{
										MatchFields: []v1.NodeSelectorRequirement{
											{
												Key:      metav1.ObjectNameField,
												Operator: v1.NodeSelectorOpIn,
												Values:   []string{"node_1"},
											},
										},
									},
								},
							},
						},
					},
				},
			},
			nodeName: "node_1",
			fits:     true,
			name:     "Pod with matchFields using In operator that matches the existing node",
		},
		{
			pod: &v1.Pod{
				Spec: v1.PodSpec{
					Affinity: &v1.Affinity{
						NodeAffinity: &v1.NodeAffinity{
							RequiredDuringSchedulingIgnoredDuringExecution: &v1.NodeSelector{
								NodeSelectorTerms: []v1.NodeSelectorTerm{
									{
										MatchFields: []v1.NodeSelectorRequirement{
											{
												Key:      metav1.ObjectNameField,
												Operator: v1.NodeSelectorOpIn,
												Values:   []string{"node_1"},
											},
										},
									},
								},
							},
						},
					},
				},
			},
			nodeName: "node_2",
			fits:     false,
			name:     "Pod with matchFields using In operator that does not match the existing node",
		},
		{
			pod: &v1.Pod{
				Spec: v1.PodSpec{
					Affinity: &v1.Affinity{
						NodeAffinity: &v1.NodeAffinity{
							RequiredDuringSchedulingIgnoredDuringExecution: &v1.NodeSelector{
								NodeSelectorTerms: []v1.NodeSelectorTerm{
									{
										MatchFields: []v1.NodeSelectorRequirement{
											{
												Key:      metav1.ObjectNameField,
												Operator: v1.NodeSelectorOpIn,
												Values:   []string{"node_1"},
											},
										},
									},
									{
										MatchExpressions: []v1.NodeSelectorRequirement{
											{
												Key:      "foo",
												Operator: v1.NodeSelectorOpIn,
												Values:   []string{"bar"},
											},
										},
									},
								},
							},
						},
					},
				},
			},
			nodeName: "node_2",
			labels:   map[string]string{"foo": "bar"},
			fits:     true,
			name:     "Pod with two terms: matchFields does not match, but matchExpressions matches",
		},
		{
			pod: &v1.Pod{
				Spec: v1.PodSpec{
					Affinity: &v1.Affinity{
						NodeAffinity: &v1.NodeAffinity{
							RequiredDuringSchedulingIgnoredDuringExecution: &v1.NodeSelector{
								NodeSelectorTerms: []v1.NodeSelectorTerm{
									{
										MatchFields: []v1.NodeSelectorRequirement{
											{
												Key:      metav1.ObjectNameField,
												Operator: v1.NodeSelectorOpIn,
												Values:   []string{"node_1"},
											},
										},
										MatchExpressions: []v1.NodeSelectorRequirement{
											{
												Key:      "foo",
												Operator: v1.NodeSelectorOpIn,
												Values:   []string{"bar"},
											},
										},
									},
								},
							},
						},
					},
				},
			},
			nodeName: "node_2",
			labels:   map[string]string{"foo": "bar"},
			fits:     false,
			name:     "Pod with one term: matchFields does not match, but matchExpressions matches",
		},
		{
			pod: &v1.Pod{
				Spec: v1.PodSpec{
					Affinity: &v1.Affinity{
						NodeAffinity: &v1.NodeAffinity{
							RequiredDuringSchedulingIgnoredDuringExecution: &v1.NodeSelector{
								NodeSelectorTerms: []v1.NodeSelectorTerm{
									{
										MatchFields: []v1.NodeSelectorRequirement{
											{
												Key:      metav1.ObjectNameField,
												Operator: v1.NodeSelectorOpIn,
												Values:   []string{"node_1"},
											},
										},
										MatchExpressions: []v1.NodeSelectorRequirement{
											{
												Key:      "foo",
												Operator: v1.NodeSelectorOpIn,
												Values:   []string{"bar"},
											},
										},
									},
								},
							},
						},
					},
				},
			},
			nodeName: "node_1",
			labels:   map[string]string{"foo": "bar"},
			fits:     true,
			name:     "Pod with one term: both matchFields and matchExpressions match",
		},
		{
			pod: &v1.Pod{
				Spec: v1.PodSpec{
					Affinity: &v1.Affinity{
						NodeAffinity: &v1.NodeAffinity{
							RequiredDuringSchedulingIgnoredDuringExecution: &v1.NodeSelector{
								NodeSelectorTerms: []v1.NodeSelectorTerm{
									{
										MatchFields: []v1.NodeSelectorRequirement{
											{
												Key:      metav1.ObjectNameField,
												Operator: v1.NodeSelectorOpIn,
												Values:   []string{"node_1"},
											},
										},
									},
									{
										MatchExpressions: []v1.NodeSelectorRequirement{
											{
												Key:      "foo",
												Operator: v1.NodeSelectorOpIn,
												Values:   []string{"not-match-to-bar"},
											},
										},
									},
								},
							},
						},
					},
				},
			},
			nodeName: "node_2",
			labels:   map[string]string{"foo": "bar"},
			fits:     false,
			name:     "Pod with two terms: both matchFields and matchExpressions do not match",
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			node := v1.Node{ObjectMeta: metav1.ObjectMeta{
				Name:   test.nodeName,
				Labels: test.labels,
			}}
			nodeInfo := framework.NewNodeInfo()
			nodeInfo.SetNode(&node)
			_, cycleState, err := predicateManager.PreFilter(test.pod, true)
			assert.NilError(t, err)
			assert.Assert(t, cycleState != nil)
			pluginErr := predicateManager.Filter(test.pod, nodeInfo, cycleState, true)
			if (pluginErr == nil) != test.fits {
				t.Errorf("%s expected fit state '%t' did not match real state and err = %v", test.name, test.fits, pluginErr)
			}
		})
	}
}

func newResourcePod(usage ...framework.Resource) *v1.Pod {
	var containers []v1.Container
	for _, req := range usage {
		rl := v1.ResourceList{}
		if req.MilliCPU > 0 {
			rl[v1.ResourceCPU] = *resource.NewMilliQuantity(req.MilliCPU, resource.DecimalSI)
		}
		if req.Memory > 0 {
			rl[v1.ResourceMemory] = *resource.NewQuantity(req.Memory, resource.DecimalSI)
		}
		if req.EphemeralStorage > 0 {
			rl[v1.ResourceEphemeralStorage] = *resource.NewQuantity(req.EphemeralStorage, resource.DecimalSI)
		}
		if req.AllowedPodNumber > 0 {
			rl[v1.ResourcePods] = *resource.NewQuantity(int64(req.AllowedPodNumber), resource.DecimalSI)
		}
		for k, v := range req.ScalarResources {
			rl[k] = *resource.NewQuantity(v, resource.DecimalSI)
		}
		containers = append(containers, v1.Container{
			Resources: v1.ResourceRequirements{Requests: rl},
		})
	}
	return &v1.Pod{
		Spec: v1.PodSpec{
			Containers: containers,
		},
	}
}

func makeResources(milliCPU, memory, pods, extendedA, storage, hugePageA int64) v1.ResourceList {
	return v1.ResourceList{
		v1.ResourceCPU:              *resource.NewMilliQuantity(milliCPU, resource.DecimalSI),
		v1.ResourceMemory:           *resource.NewQuantity(memory, resource.BinarySI),
		v1.ResourcePods:             *resource.NewQuantity(pods, resource.DecimalSI),
		extendedResourceA:           *resource.NewQuantity(extendedA, resource.DecimalSI),
		v1.ResourceEphemeralStorage: *resource.NewQuantity(storage, resource.BinarySI),
		hugePageResourceA:           *resource.NewQuantity(hugePageA, resource.BinarySI),
	}
}

func newPodWithPort(hostPorts ...int) *v1.Pod {
	var networkPorts []v1.ContainerPort
	for _, port := range hostPorts {
		networkPorts = append(networkPorts, v1.ContainerPort{HostPort: int32(port)}) // nolint: gosec
	}
	return &v1.Pod{
		Spec: v1.PodSpec{
			Containers: []v1.Container{
				{
					Ports: networkPorts,
				},
			},
		},
	}
}

func TestEnableOptionalKubernetesFeatureGates(t *testing.T) {
	EnableOptionalKubernetesFeatureGates()
	assert.Assert(t, feature.DefaultFeatureGate.Enabled(features.PodLevelResources), "pod level resources not enabled")
	assert.Assert(t, feature.DefaultFeatureGate.Enabled(features.InPlacePodVerticalScaling), "in-place pod vertical scaling not enabled")
	assert.Assert(t, feature.DefaultFeatureGate.Enabled(features.InterPodAffinityHostnameFastPath), "inter-pod affinity hostname fast path not enabled")
}

func TestSetFeatureGate(t *testing.T) {
	beta := featuregate.FeatureSpec{Default: true, PreRelease: featuregate.Beta}
	alpha := featuregate.FeatureSpec{Default: false, PreRelease: featuregate.Alpha}
	locked := featuregate.FeatureSpec{Default: true, PreRelease: featuregate.GA, LockToDefault: true}
	tests := map[string]struct {
		spec    featuregate.FeatureSpec
		enable  bool
		fails   bool
		enabled bool
	}{
		"turn off a beta feature":   {spec: beta},
		"turn on an alpha feature":  {spec: alpha, enable: true, enabled: true},
		"turn on a locked feature":  {spec: locked, enable: true, enabled: true},
		"turn off a locked feature": {spec: locked, fails: true, enabled: true},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			gate := featuregate.NewFeatureGate()
			err := gate.Add(map[featuregate.Feature]featuregate.FeatureSpec{"TestFeature": tc.spec, "OtherFeature": beta})
			assert.NilError(t, err, "failed to add the features")
			assert.Equal(t, SetFeatureGate(gate, "TestFeature", tc.enable) != nil, tc.fails, "unexpected error")
			assert.Equal(t, gate.Enabled("TestFeature"), tc.enabled, "unexpected feature state")
			// a refused change must not break later ones
			assert.NilError(t, SetFeatureGate(gate, "OtherFeature", false), "failed to turn off another feature")
			assert.Assert(t, !gate.Enabled("OtherFeature"), "other feature not turned off")
		})
	}
}

func TestDisableUnsupportedDRAFeatures(t *testing.T) {
	beta := featuregate.FeatureSpec{Default: true, PreRelease: featuregate.Beta}
	locked := featuregate.FeatureSpec{Default: true, PreRelease: featuregate.GA, LockToDefault: true}
	tests := map[string]struct {
		extendedResourceSpec   featuregate.FeatureSpec
		serverExtendedResource bool
		extendedResource       bool
	}{
		"server with extended resources":    {extendedResourceSpec: beta, serverExtendedResource: true, extendedResource: true},
		"server without extended resources": {extendedResourceSpec: beta},
		// as in k8s 1.37: the refused DRAExtendedResource must not keep DRADeviceBindingConditions on
		"locked extended resources": {extendedResourceSpec: locked, extendedResource: true},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			gate := featuregate.NewFeatureGate()
			err := gate.Add(map[featuregate.Feature]featuregate.FeatureSpec{
				features.DRAExtendedResource: tc.extendedResourceSpec, features.DRADeviceBindingConditions: beta})
			assert.NilError(t, err, "failed to add the features")
			DisableUnsupportedDRAFeatures(gate, tc.serverExtendedResource)
			assert.Equal(t, gate.Enabled(features.DRAExtendedResource), tc.extendedResource, "unexpected DRAExtendedResource state")
			assert.Assert(t, !gate.Enabled(features.DRADeviceBindingConditions), "DRADeviceBindingConditions not turned off")
		})
	}
}

func TestRunGeneralPredicates(t *testing.T) {
	ep := enabledPlugins(noderesources.Name, nodename.Name, nodeports.Name, nodevolumelimits.CSIName)
	handle, _ := getFrameworkHandle()
	config, err := DefaultConfig()
	assert.NilError(t, err)
	predicateManager := newPredicateManagerInternal(handle, plugins.NewInTreeRegistry(), config, ep, ep, ep, ep, nil, nil)

	resourceTests := []struct {
		pod      *v1.Pod
		nodeInfo *framework.NodeInfo
		node     *v1.Node
		fits     bool
		name     string
		wErr     error
	}{
		{
			pod: &v1.Pod{},
			nodeInfo: framework.NewNodeInfo(
				newResourcePod(framework.Resource{MilliCPU: 9, Memory: 19})),
			node: &v1.Node{
				ObjectMeta: metav1.ObjectMeta{Name: "machine1"},
				Status:     v1.NodeStatus{Capacity: makeResources(10, 20, 32, 0, 0, 0), Allocatable: makeResources(10, 20, 32, 0, 0, 0)},
			},
			fits: true,
			wErr: nil,
			name: "no resources/port/host requested always fits",
		},
		{
			pod: newResourcePod(framework.Resource{MilliCPU: 8, Memory: 10}),
			nodeInfo: framework.NewNodeInfo(
				newResourcePod(framework.Resource{MilliCPU: 5, Memory: 19})),
			node: &v1.Node{
				ObjectMeta: metav1.ObjectMeta{Name: "machine1"},
				Status:     v1.NodeStatus{Capacity: makeResources(10, 20, 32, 0, 0, 0), Allocatable: makeResources(10, 20, 32, 0, 0, 0)},
			},
			fits: false,
			wErr: nil,
			name: "not enough cpu and memory resource",
		},
		{
			pod: &v1.Pod{
				Spec: v1.PodSpec{
					NodeName: "machine2",
				},
			},
			nodeInfo: framework.NewNodeInfo(),
			node: &v1.Node{
				ObjectMeta: metav1.ObjectMeta{Name: "machine1"},
				Status:     v1.NodeStatus{Capacity: makeResources(10, 20, 32, 0, 0, 0), Allocatable: makeResources(10, 20, 32, 0, 0, 0)},
			},
			fits: false,
			wErr: nil,
			name: "host not match",
		},
		{
			pod:      newPodWithPort(123),
			nodeInfo: framework.NewNodeInfo(newPodWithPort(123)),
			node: &v1.Node{
				ObjectMeta: metav1.ObjectMeta{Name: "machine1"},
				Status:     v1.NodeStatus{Capacity: makeResources(10, 20, 32, 0, 0, 0), Allocatable: makeResources(10, 20, 32, 0, 0, 0)},
			},
			fits: false,
			wErr: nil,
			name: "host port conflict",
		},
	}
	for _, test := range resourceTests {
		t.Run(test.name, func(t *testing.T) {
			test.nodeInfo.SetNode(test.node)
			_, cycleState, err := predicateManager.PreFilter(test.pod, true)
			assert.NilError(t, err)
			assert.Assert(t, cycleState != nil)
			pluginErr := predicateManager.Filter(test.pod, test.nodeInfo, cycleState, true)
			if (pluginErr == nil) != test.fits {
				t.Errorf("%s expected fit state '%t' did not match real state and err = %v", test.name, test.fits, pluginErr)
			}
		})
	}
}

//nolint:funlen
func TestInterPodAffinity(t *testing.T) {
	ep := enabledPlugins(interpodaffinity.Name, nodeaffinity.Name)
	handle, lister := getFrameworkHandle()
	config, err := DefaultConfig()
	assert.NilError(t, err)
	predicateManager := newPredicateManagerInternal(handle, plugins.NewInTreeRegistry(), config, ep, ep, ep, ep, nil, nil)

	podLabel := map[string]string{"service": "securityscan"}
	labels1 := map[string]string{
		"region": "r1",
		"zone":   "z11",
	}
	podLabel2 := map[string]string{"security": "S1"}
	node1 := v1.Node{ObjectMeta: metav1.ObjectMeta{Name: "machine1", Labels: labels1}}
	tests := []struct {
		pod  *v1.Pod
		pods []*v1.Pod
		node *v1.Node
		fits bool
		name string
	}{
		{
			pod:  new(v1.Pod),
			node: &node1,
			fits: true,
			name: "A pod that has no required pod affinity scheduling rules can schedule onto a node with no existing pods",
		},
		{
			pod: &v1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Labels: podLabel2,
				},
				Spec: v1.PodSpec{
					Affinity: &v1.Affinity{
						PodAffinity: &v1.PodAffinity{
							RequiredDuringSchedulingIgnoredDuringExecution: []v1.PodAffinityTerm{
								{
									LabelSelector: &metav1.LabelSelector{
										MatchExpressions: []metav1.LabelSelectorRequirement{
											{
												Key:      "service",
												Operator: metav1.LabelSelectorOpIn,
												Values:   []string{"securityscan", "value2"},
											},
										},
									},
									TopologyKey: "region",
								},
							},
						},
					},
				},
			},
			pods: []*v1.Pod{{Spec: v1.PodSpec{NodeName: "machine1"}, ObjectMeta: metav1.ObjectMeta{Labels: podLabel}}},
			node: &node1,
			fits: true,
			name: "satisfies with requiredDuringSchedulingIgnoredDuringExecution in PodAffinity using In operator that matches the existing pod",
		},
		{
			pod: &v1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Labels: podLabel2,
				},
				Spec: v1.PodSpec{
					Affinity: &v1.Affinity{
						PodAffinity: &v1.PodAffinity{
							RequiredDuringSchedulingIgnoredDuringExecution: []v1.PodAffinityTerm{
								{
									LabelSelector: &metav1.LabelSelector{
										MatchExpressions: []metav1.LabelSelectorRequirement{
											{
												Key:      "service",
												Operator: metav1.LabelSelectorOpNotIn,
												Values:   []string{"securityscan3", "value3"},
											},
										},
									},
									TopologyKey: "region",
								},
							},
						},
					},
				},
			},
			pods: []*v1.Pod{{Spec: v1.PodSpec{NodeName: "machine1"}, ObjectMeta: metav1.ObjectMeta{Labels: podLabel}}},
			node: &node1,
			fits: true,
			name: "satisfies the pod with requiredDuringSchedulingIgnoredDuringExecution in PodAffinity using not in operator in labelSelector that matches the existing pod",
		},
		{
			pod: &v1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Labels: podLabel2,
				},
				Spec: v1.PodSpec{
					Affinity: &v1.Affinity{
						PodAffinity: &v1.PodAffinity{
							RequiredDuringSchedulingIgnoredDuringExecution: []v1.PodAffinityTerm{
								{
									LabelSelector: &metav1.LabelSelector{
										MatchExpressions: []metav1.LabelSelectorRequirement{
											{
												Key:      "service",
												Operator: metav1.LabelSelectorOpIn,
												Values:   []string{"securityscan", "value2"},
											},
										},
									},
									Namespaces: []string{"DiffNameSpace"},
								},
							},
						},
					},
				},
			},
			pods: []*v1.Pod{{Spec: v1.PodSpec{NodeName: "machine1"}, ObjectMeta: metav1.ObjectMeta{Labels: podLabel, Namespace: "ns"}}},
			node: &node1,
			fits: false,
			name: "Does not satisfy the PodAffinity with labelSelector because of diff Namespace",
		},
		{
			pod: &v1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Labels: podLabel,
				},
				Spec: v1.PodSpec{
					Affinity: &v1.Affinity{
						PodAffinity: &v1.PodAffinity{
							RequiredDuringSchedulingIgnoredDuringExecution: []v1.PodAffinityTerm{
								{
									LabelSelector: &metav1.LabelSelector{
										MatchExpressions: []metav1.LabelSelectorRequirement{
											{
												Key:      "service",
												Operator: metav1.LabelSelectorOpIn,
												Values:   []string{"antivirusscan", "value2"},
											},
										},
									},
								},
							},
						},
					},
				},
			},
			pods: []*v1.Pod{{Spec: v1.PodSpec{NodeName: "machine1"}, ObjectMeta: metav1.ObjectMeta{Labels: podLabel}}},
			node: &node1,
			fits: false,
			name: "Doesn't satisfy the PodAffinity because of unmatching labelSelector with the existing pod",
		},
		{
			pod: &v1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Labels: podLabel2,
				},
				Spec: v1.PodSpec{
					Affinity: &v1.Affinity{
						PodAffinity: &v1.PodAffinity{
							RequiredDuringSchedulingIgnoredDuringExecution: []v1.PodAffinityTerm{
								{
									LabelSelector: &metav1.LabelSelector{
										MatchExpressions: []metav1.LabelSelectorRequirement{
											{
												Key:      "service",
												Operator: metav1.LabelSelectorOpExists,
											}, {
												Key:      "wrongkey",
												Operator: metav1.LabelSelectorOpDoesNotExist,
											},
										},
									},
									TopologyKey: "region",
								}, {
									LabelSelector: &metav1.LabelSelector{
										MatchExpressions: []metav1.LabelSelectorRequirement{
											{
												Key:      "service",
												Operator: metav1.LabelSelectorOpIn,
												Values:   []string{"securityscan"},
											}, {
												Key:      "service",
												Operator: metav1.LabelSelectorOpNotIn,
												Values:   []string{"WrongValue"},
											},
										},
									},
									TopologyKey: "region",
								},
							},
						},
					},
				},
			},
			pods: []*v1.Pod{{Spec: v1.PodSpec{NodeName: "machine1"}, ObjectMeta: metav1.ObjectMeta{Labels: podLabel}}},
			node: &node1,
			fits: true,
			name: "satisfies the PodAffinity with different label Operators in multiple RequiredDuringSchedulingIgnoredDuringExecution ",
		},
		{
			pod: &v1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Labels: podLabel2,
				},
				Spec: v1.PodSpec{
					Affinity: &v1.Affinity{
						PodAffinity: &v1.PodAffinity{
							RequiredDuringSchedulingIgnoredDuringExecution: []v1.PodAffinityTerm{
								{
									LabelSelector: &metav1.LabelSelector{
										MatchExpressions: []metav1.LabelSelectorRequirement{
											{
												Key:      "service",
												Operator: metav1.LabelSelectorOpExists,
											}, {
												Key:      "wrongkey",
												Operator: metav1.LabelSelectorOpDoesNotExist,
											},
										},
									},
									TopologyKey: "region",
								}, {
									LabelSelector: &metav1.LabelSelector{
										MatchExpressions: []metav1.LabelSelectorRequirement{
											{
												Key:      "service",
												Operator: metav1.LabelSelectorOpIn,
												Values:   []string{"securityscan2"},
											}, {
												Key:      "service",
												Operator: metav1.LabelSelectorOpNotIn,
												Values:   []string{"WrongValue"},
											},
										},
									},
									TopologyKey: "region",
								},
							},
						},
					},
				},
			},
			pods: []*v1.Pod{{Spec: v1.PodSpec{NodeName: "machine1"}, ObjectMeta: metav1.ObjectMeta{Labels: podLabel}}},
			node: &node1,
			fits: false,
			name: "The labelSelector requirements(items of matchExpressions) are ANDed, the pod cannot schedule onto the node because one of the matchExpression item don't match.",
		},
		{
			pod: &v1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Labels: podLabel2,
				},
				Spec: v1.PodSpec{
					Affinity: &v1.Affinity{
						PodAffinity: &v1.PodAffinity{
							RequiredDuringSchedulingIgnoredDuringExecution: []v1.PodAffinityTerm{
								{
									LabelSelector: &metav1.LabelSelector{
										MatchExpressions: []metav1.LabelSelectorRequirement{
											{
												Key:      "service",
												Operator: metav1.LabelSelectorOpIn,
												Values:   []string{"securityscan", "value2"},
											},
										},
									},
									TopologyKey: "region",
								},
							},
						},
						PodAntiAffinity: &v1.PodAntiAffinity{
							RequiredDuringSchedulingIgnoredDuringExecution: []v1.PodAffinityTerm{
								{
									LabelSelector: &metav1.LabelSelector{
										MatchExpressions: []metav1.LabelSelectorRequirement{
											{
												Key:      "service",
												Operator: metav1.LabelSelectorOpIn,
												Values:   []string{"antivirusscan", "value2"},
											},
										},
									},
									TopologyKey: "node",
								},
							},
						},
					},
				},
			},
			pods: []*v1.Pod{{Spec: v1.PodSpec{NodeName: "machine1"}, ObjectMeta: metav1.ObjectMeta{Labels: podLabel}}},
			node: &node1,
			fits: true,
			name: "satisfies the PodAffinity and PodAntiAffinity with the existing pod",
		},
		{
			pod: &v1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Labels: podLabel2,
				},
				Spec: v1.PodSpec{
					Affinity: &v1.Affinity{
						PodAffinity: &v1.PodAffinity{
							RequiredDuringSchedulingIgnoredDuringExecution: []v1.PodAffinityTerm{
								{
									LabelSelector: &metav1.LabelSelector{
										MatchExpressions: []metav1.LabelSelectorRequirement{
											{
												Key:      "service",
												Operator: metav1.LabelSelectorOpIn,
												Values:   []string{"securityscan", "value2"},
											},
										},
									},
									TopologyKey: "region",
								},
							},
						},
						PodAntiAffinity: &v1.PodAntiAffinity{
							RequiredDuringSchedulingIgnoredDuringExecution: []v1.PodAffinityTerm{
								{
									LabelSelector: &metav1.LabelSelector{
										MatchExpressions: []metav1.LabelSelectorRequirement{
											{
												Key:      "service",
												Operator: metav1.LabelSelectorOpIn,
												Values:   []string{"antivirusscan", "value2"},
											},
										},
									},
									TopologyKey: "node",
								},
							},
						},
					},
				},
			},
			pods: []*v1.Pod{
				{
					Spec: v1.PodSpec{
						NodeName: "machine1",
						Affinity: &v1.Affinity{
							PodAntiAffinity: &v1.PodAntiAffinity{
								RequiredDuringSchedulingIgnoredDuringExecution: []v1.PodAffinityTerm{
									{
										LabelSelector: &metav1.LabelSelector{
											MatchExpressions: []metav1.LabelSelectorRequirement{
												{
													Key:      "service",
													Operator: metav1.LabelSelectorOpIn,
													Values:   []string{"antivirusscan", "value2"},
												},
											},
										},
										TopologyKey: "node",
									},
								},
							},
						},
					},
					ObjectMeta: metav1.ObjectMeta{Labels: podLabel},
				},
			},
			node: &node1,
			fits: true,
			name: "satisfies the PodAffinity and PodAntiAffinity and PodAntiAffinity symmetry with the existing pod",
		},
		{
			pod: &v1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Labels: podLabel2,
				},
				Spec: v1.PodSpec{
					Affinity: &v1.Affinity{
						PodAffinity: &v1.PodAffinity{
							RequiredDuringSchedulingIgnoredDuringExecution: []v1.PodAffinityTerm{
								{
									LabelSelector: &metav1.LabelSelector{
										MatchExpressions: []metav1.LabelSelectorRequirement{
											{
												Key:      "service",
												Operator: metav1.LabelSelectorOpIn,
												Values:   []string{"securityscan", "value2"},
											},
										},
									},
									TopologyKey: "region",
								},
							},
						},
						PodAntiAffinity: &v1.PodAntiAffinity{
							RequiredDuringSchedulingIgnoredDuringExecution: []v1.PodAffinityTerm{
								{
									LabelSelector: &metav1.LabelSelector{
										MatchExpressions: []metav1.LabelSelectorRequirement{
											{
												Key:      "service",
												Operator: metav1.LabelSelectorOpIn,
												Values:   []string{"securityscan", "value2"},
											},
										},
									},
									TopologyKey: "zone",
								},
							},
						},
					},
				},
			},
			pods: []*v1.Pod{{Spec: v1.PodSpec{NodeName: "machine1"}, ObjectMeta: metav1.ObjectMeta{Labels: podLabel}}},
			node: &node1,
			fits: false,
			name: "satisfies the PodAffinity but doesn't satisfy the PodAntiAffinity with the existing pod",
		},
		{
			pod: &v1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Labels: podLabel,
				},
				Spec: v1.PodSpec{
					Affinity: &v1.Affinity{
						PodAffinity: &v1.PodAffinity{
							RequiredDuringSchedulingIgnoredDuringExecution: []v1.PodAffinityTerm{
								{
									LabelSelector: &metav1.LabelSelector{
										MatchExpressions: []metav1.LabelSelectorRequirement{
											{
												Key:      "service",
												Operator: metav1.LabelSelectorOpIn,
												Values:   []string{"securityscan", "value2"},
											},
										},
									},
									TopologyKey: "region",
								},
							},
						},
						PodAntiAffinity: &v1.PodAntiAffinity{
							RequiredDuringSchedulingIgnoredDuringExecution: []v1.PodAffinityTerm{
								{
									LabelSelector: &metav1.LabelSelector{
										MatchExpressions: []metav1.LabelSelectorRequirement{
											{
												Key:      "service",
												Operator: metav1.LabelSelectorOpIn,
												Values:   []string{"antivirusscan", "value2"},
											},
										},
									},
									TopologyKey: "node",
								},
							},
						},
					},
				},
			},
			pods: []*v1.Pod{
				{
					Spec: v1.PodSpec{
						NodeName: "machine1",
						Affinity: &v1.Affinity{
							PodAntiAffinity: &v1.PodAntiAffinity{
								RequiredDuringSchedulingIgnoredDuringExecution: []v1.PodAffinityTerm{
									{
										LabelSelector: &metav1.LabelSelector{
											MatchExpressions: []metav1.LabelSelectorRequirement{
												{
													Key:      "service",
													Operator: metav1.LabelSelectorOpIn,
													Values:   []string{"securityscan", "value2"},
												},
											},
										},
										TopologyKey: "zone",
									},
								},
							},
						},
					},
					ObjectMeta: metav1.ObjectMeta{Labels: podLabel},
				},
			},
			node: &node1,
			fits: false,
			name: "satisfies the PodAffinity and PodAntiAffinity but doesn't satisfy PodAntiAffinity symmetry with the existing pod",
		},
		{
			pod: &v1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Labels: podLabel,
				},
				Spec: v1.PodSpec{
					Affinity: &v1.Affinity{
						PodAffinity: &v1.PodAffinity{
							RequiredDuringSchedulingIgnoredDuringExecution: []v1.PodAffinityTerm{
								{
									LabelSelector: &metav1.LabelSelector{
										MatchExpressions: []metav1.LabelSelectorRequirement{
											{
												Key:      "service",
												Operator: metav1.LabelSelectorOpNotIn,
												Values:   []string{"securityscan", "value2"},
											},
										},
									},
									TopologyKey: "region",
								},
							},
						},
					},
				},
			},
			pods: []*v1.Pod{{Spec: v1.PodSpec{NodeName: "machine2"}, ObjectMeta: metav1.ObjectMeta{Labels: podLabel}}},
			node: &node1,
			fits: false,
			name: "pod matches its own Label in PodAffinity and that matches the existing pod Labels",
		},
		{
			pod: &v1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Labels: podLabel,
				},
			},
			pods: []*v1.Pod{
				{
					Spec: v1.PodSpec{NodeName: "machine1",
						Affinity: &v1.Affinity{
							PodAntiAffinity: &v1.PodAntiAffinity{
								RequiredDuringSchedulingIgnoredDuringExecution: []v1.PodAffinityTerm{
									{
										LabelSelector: &metav1.LabelSelector{
											MatchExpressions: []metav1.LabelSelectorRequirement{
												{
													Key:      "service",
													Operator: metav1.LabelSelectorOpIn,
													Values:   []string{"securityscan", "value2"},
												},
											},
										},
										TopologyKey: "zone",
									},
								},
							},
						},
					},
					ObjectMeta: metav1.ObjectMeta{Labels: podLabel},
				},
			},
			node: &node1,
			fits: false,
			name: "verify that PodAntiAffinity from existing pod is respected when pod has no AntiAffinity constraints. doesn't satisfy PodAntiAffinity symmetry with the existing pod",
		},
		{
			pod: &v1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Labels: podLabel,
				},
			},
			pods: []*v1.Pod{
				{
					Spec: v1.PodSpec{NodeName: "machine1",
						Affinity: &v1.Affinity{
							PodAntiAffinity: &v1.PodAntiAffinity{
								RequiredDuringSchedulingIgnoredDuringExecution: []v1.PodAffinityTerm{
									{
										LabelSelector: &metav1.LabelSelector{
											MatchExpressions: []metav1.LabelSelectorRequirement{
												{
													Key:      "service",
													Operator: metav1.LabelSelectorOpNotIn,
													Values:   []string{"securityscan", "value2"},
												},
											},
										},
										TopologyKey: "zone",
									},
								},
							},
						},
					},
					ObjectMeta: metav1.ObjectMeta{Labels: podLabel},
				},
			},
			node: &node1,
			fits: true,
			name: "verify that PodAntiAffinity from existing pod is respected when pod has no AntiAffinity constraints. satisfy PodAntiAffinity symmetry with the existing pod",
		},
		{
			pod: &v1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Labels: podLabel,
				},
				Spec: v1.PodSpec{
					Affinity: &v1.Affinity{
						PodAntiAffinity: &v1.PodAntiAffinity{
							RequiredDuringSchedulingIgnoredDuringExecution: []v1.PodAffinityTerm{
								{
									LabelSelector: &metav1.LabelSelector{
										MatchExpressions: []metav1.LabelSelectorRequirement{
											{
												Key:      "service",
												Operator: metav1.LabelSelectorOpExists,
											},
										},
									},
									TopologyKey: "region",
								},
								{
									LabelSelector: &metav1.LabelSelector{
										MatchExpressions: []metav1.LabelSelectorRequirement{
											{
												Key:      "security",
												Operator: metav1.LabelSelectorOpExists,
											},
										},
									},
									TopologyKey: "region",
								},
							},
						},
					},
				},
			},
			pods: []*v1.Pod{
				{
					ObjectMeta: metav1.ObjectMeta{Labels: podLabel2},
					Spec: v1.PodSpec{NodeName: "machine1",
						Affinity: &v1.Affinity{
							PodAntiAffinity: &v1.PodAntiAffinity{
								RequiredDuringSchedulingIgnoredDuringExecution: []v1.PodAffinityTerm{
									{
										LabelSelector: &metav1.LabelSelector{
											MatchExpressions: []metav1.LabelSelectorRequirement{
												{
													Key:      "security",
													Operator: metav1.LabelSelectorOpExists,
												},
											},
										},
										TopologyKey: "zone",
									},
								},
							},
						},
					},
				},
			},
			node: &node1,
			fits: false,
			name: "satisfies the PodAntiAffinity with existing pod but doesn't satisfy PodAntiAffinity symmetry with incoming pod",
		},
		{
			pod: &v1.Pod{
				ObjectMeta: metav1.ObjectMeta{Labels: podLabel},
				Spec: v1.PodSpec{
					Affinity: &v1.Affinity{
						PodAntiAffinity: &v1.PodAntiAffinity{
							RequiredDuringSchedulingIgnoredDuringExecution: []v1.PodAffinityTerm{
								{
									LabelSelector: &metav1.LabelSelector{
										MatchExpressions: []metav1.LabelSelectorRequirement{
											{
												Key:      "service",
												Operator: metav1.LabelSelectorOpExists,
											},
										},
									},
									TopologyKey: "zone",
								},
								{
									LabelSelector: &metav1.LabelSelector{
										MatchExpressions: []metav1.LabelSelectorRequirement{
											{
												Key:      "security",
												Operator: metav1.LabelSelectorOpExists,
											},
										},
									},
									TopologyKey: "zone",
								},
							},
						},
					},
				},
			},
			pods: []*v1.Pod{
				{
					ObjectMeta: metav1.ObjectMeta{Labels: podLabel2},
					Spec: v1.PodSpec{
						NodeName: "machine1",
						Affinity: &v1.Affinity{
							PodAntiAffinity: &v1.PodAntiAffinity{
								RequiredDuringSchedulingIgnoredDuringExecution: []v1.PodAffinityTerm{
									{
										LabelSelector: &metav1.LabelSelector{
											MatchExpressions: []metav1.LabelSelectorRequirement{
												{
													Key:      "security",
													Operator: metav1.LabelSelectorOpExists,
												},
											},
										},
										TopologyKey: "zone",
									},
								},
							},
						},
					},
				},
			},
			node: &node1,
			fits: false,
			name: "PodAntiAffinity symmetry check a1: incoming pod and existing pod partially match each other on AffinityTerms",
		},
		{
			pod: &v1.Pod{
				ObjectMeta: metav1.ObjectMeta{Labels: podLabel2},
				Spec: v1.PodSpec{
					Affinity: &v1.Affinity{
						PodAntiAffinity: &v1.PodAntiAffinity{
							RequiredDuringSchedulingIgnoredDuringExecution: []v1.PodAffinityTerm{
								{
									LabelSelector: &metav1.LabelSelector{
										MatchExpressions: []metav1.LabelSelectorRequirement{
											{
												Key:      "security",
												Operator: metav1.LabelSelectorOpExists,
											},
										},
									},
									TopologyKey: "zone",
								},
							},
						},
					},
				},
			},
			pods: []*v1.Pod{
				{
					ObjectMeta: metav1.ObjectMeta{Labels: podLabel},
					Spec: v1.PodSpec{
						NodeName: "machine1",
						Affinity: &v1.Affinity{
							PodAntiAffinity: &v1.PodAntiAffinity{
								RequiredDuringSchedulingIgnoredDuringExecution: []v1.PodAffinityTerm{
									{
										LabelSelector: &metav1.LabelSelector{
											MatchExpressions: []metav1.LabelSelectorRequirement{
												{
													Key:      "service",
													Operator: metav1.LabelSelectorOpExists,
												},
											},
										},
										TopologyKey: "zone",
									},
									{
										LabelSelector: &metav1.LabelSelector{
											MatchExpressions: []metav1.LabelSelectorRequirement{
												{
													Key:      "security",
													Operator: metav1.LabelSelectorOpExists,
												},
											},
										},
										TopologyKey: "zone",
									},
								},
							},
						},
					},
				},
			},
			node: &node1,
			fits: false,
			name: "PodAntiAffinity symmetry check a2: incoming pod and existing pod partially match each other on AffinityTerms",
		},
		{
			pod: &v1.Pod{
				ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{"abc": "", "xyz": ""}},
				Spec: v1.PodSpec{
					Affinity: &v1.Affinity{
						PodAntiAffinity: &v1.PodAntiAffinity{
							RequiredDuringSchedulingIgnoredDuringExecution: []v1.PodAffinityTerm{
								{
									LabelSelector: &metav1.LabelSelector{
										MatchExpressions: []metav1.LabelSelectorRequirement{
											{
												Key:      "abc",
												Operator: metav1.LabelSelectorOpExists,
											},
										},
									},
									TopologyKey: "zone",
								},
								{
									LabelSelector: &metav1.LabelSelector{
										MatchExpressions: []metav1.LabelSelectorRequirement{
											{
												Key:      "def",
												Operator: metav1.LabelSelectorOpExists,
											},
										},
									},
									TopologyKey: "zone",
								},
							},
						},
					},
				},
			},
			pods: []*v1.Pod{
				{
					ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{"def": "", "xyz": ""}},
					Spec: v1.PodSpec{
						NodeName: "machine1",
						Affinity: &v1.Affinity{
							PodAntiAffinity: &v1.PodAntiAffinity{
								RequiredDuringSchedulingIgnoredDuringExecution: []v1.PodAffinityTerm{
									{
										LabelSelector: &metav1.LabelSelector{
											MatchExpressions: []metav1.LabelSelectorRequirement{
												{
													Key:      "abc",
													Operator: metav1.LabelSelectorOpExists,
												},
											},
										},
										TopologyKey: "zone",
									},
									{
										LabelSelector: &metav1.LabelSelector{
											MatchExpressions: []metav1.LabelSelectorRequirement{
												{
													Key:      "def",
													Operator: metav1.LabelSelectorOpExists,
												},
											},
										},
										TopologyKey: "zone",
									},
								},
							},
						},
					},
				},
			},
			node: &node1,
			fits: false,
			name: "PodAntiAffinity symmetry check b1: incoming pod and existing pod partially match each other on AffinityTerms",
		},
		{
			pod: &v1.Pod{
				ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{"def": "", "xyz": ""}},
				Spec: v1.PodSpec{
					Affinity: &v1.Affinity{
						PodAntiAffinity: &v1.PodAntiAffinity{
							RequiredDuringSchedulingIgnoredDuringExecution: []v1.PodAffinityTerm{
								{
									LabelSelector: &metav1.LabelSelector{
										MatchExpressions: []metav1.LabelSelectorRequirement{
											{
												Key:      "abc",
												Operator: metav1.LabelSelectorOpExists,
											},
										},
									},
									TopologyKey: "zone",
								},
								{
									LabelSelector: &metav1.LabelSelector{
										MatchExpressions: []metav1.LabelSelectorRequirement{
											{
												Key:      "def",
												Operator: metav1.LabelSelectorOpExists,
											},
										},
									},
									TopologyKey: "zone",
								},
							},
						},
					},
				},
			},
			pods: []*v1.Pod{
				{
					ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{"abc": "", "xyz": ""}},
					Spec: v1.PodSpec{
						NodeName: "machine1",
						Affinity: &v1.Affinity{
							PodAntiAffinity: &v1.PodAntiAffinity{
								RequiredDuringSchedulingIgnoredDuringExecution: []v1.PodAffinityTerm{
									{
										LabelSelector: &metav1.LabelSelector{
											MatchExpressions: []metav1.LabelSelectorRequirement{
												{
													Key:      "abc",
													Operator: metav1.LabelSelectorOpExists,
												},
											},
										},
										TopologyKey: "zone",
									},
									{
										LabelSelector: &metav1.LabelSelector{
											MatchExpressions: []metav1.LabelSelectorRequirement{
												{
													Key:      "def",
													Operator: metav1.LabelSelectorOpExists,
												},
											},
										},
										TopologyKey: "zone",
									},
								},
							},
						},
					},
				},
			},
			node: &node1,
			fits: false,
			name: "PodAntiAffinity symmetry check b2: incoming pod and existing pod partially match each other on AffinityTerms",
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			node := test.node
			var podsOnNode []*v1.Pod
			for _, pod := range test.pods {
				if pod.Spec.NodeName == node.Name {
					podsOnNode = append(podsOnNode, pod)
				}
			}

			nodeInfo := framework.NewNodeInfo(podsOnNode...)
			nodeInfo.SetNode(test.node)
			lister.NodeLister().Set([]fwk.NodeInfo{nodeInfo})

			_, cycleState, err := predicateManager.PreFilter(test.pod, true)
			assert.NilError(t, err)
			assert.Assert(t, cycleState != nil)
			pluginErr := predicateManager.Filter(test.pod, nodeInfo, cycleState, true)
			if (pluginErr == nil) != test.fits {
				t.Errorf("%s expected fit state '%t' did not match real state and err = %v", test.name, test.fits, pluginErr)
			}
		})
	}
}

func TestReserveAlloc(t *testing.T) {
	pod := &v1.Pod{
		Spec: v1.PodSpec{
			NodeName: "foo",
		},
	}
	node := &v1.Node{
		ObjectMeta: metav1.ObjectMeta{
			Name: "foo",
		},
	}
	nodeInfo := framework.NewNodeInfo(pod)
	nodeInfo.SetNode(node)

	// no predicates configured that are run by reservations
	ep := enabledPlugins()
	handle, _ := getFrameworkHandle()
	config, err := DefaultConfig()
	assert.NilError(t, err)
	predicateManager := newPredicateManagerInternal(handle, plugins.NewInTreeRegistry(), config, ep, ep, ep, ep, nil, nil)
	pluginErr := predicateManager.Filter(pod, nodeInfo, framework.NewCycleState(), false)
	assert.NilError(t, pluginErr, "error should have been nil, no predicates given")

	// add one predicate also run by reservations
	ep[nodeunschedulable.Name] = true
	predicateManager = newPredicateManagerInternal(handle, plugins.NewInTreeRegistry(), config, ep, ep, ep, ep, nil, nil)
	pluginErr = predicateManager.Filter(pod, nodeInfo, framework.NewCycleState(), false)
	assert.NilError(t, pluginErr, "error should have been nil, node is schedulable")

	// make the node unschedulable
	node, _, err = taints.AddOrUpdateTaint(nodeInfo.Node(), &v1.Taint{
		Key:    v1.TaintNodeUnschedulable,
		Effect: v1.TaintEffectNoSchedule,
	})
	node.Spec.Unschedulable = true
	assert.NilError(t, err, "failed to add taint")
	nodeInfo.SetNode(node)
	pluginErr = predicateManager.Filter(pod, nodeInfo, framework.NewCycleState(), false)
	if pluginErr == nil {
		t.Errorf("error should not have been nil, predicate should have failed")
	}
}

func TestReserveNodeSelector(t *testing.T) {
	labelMap1 := map[string]string{"foo": "bar"}
	labelMap2 := map[string]string{"foo2": "bar2"}
	emptyMap := map[string]string{}
	pod := &v1.Pod{
		Spec: v1.PodSpec{},
	}
	node := &v1.Node{
		ObjectMeta: metav1.ObjectMeta{
			Name: "node",
		},
	}
	nodeInfo := framework.NewNodeInfo(pod)
	nodeInfo.SetNode(node)

	ep := enabledPlugins(nodename.Name, nodeports.Name, podtopologyspread.Name, nodeaffinity.Name)
	handle, _ := getFrameworkHandle()
	config, err := DefaultConfig()
	assert.NilError(t, err)
	predicateManager := newPredicateManagerInternal(handle, plugins.NewInTreeRegistry(), config, ep, ep, ep, ep, nil, nil)

	testCases := []struct {
		name          string
		nodeLabels    map[string]string
		nodeSelectors map[string]string
		errorExpected bool
	}{
		{"Match labels", labelMap1, labelMap1, false},
		{"Missing labels", labelMap1, labelMap2, true},
		{"empty node labels", emptyMap, labelMap2, true},
		{"empty node selectors", labelMap1, emptyMap, false},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			pod.Spec.NodeSelector = tc.nodeSelectors
			node.Labels = tc.nodeLabels
			_, cycleState, err := predicateManager.PreFilter(pod, true)
			assert.NilError(t, err)
			assert.Assert(t, cycleState != nil)
			pluginErr := predicateManager.Filter(pod, nodeInfo, cycleState, false)
			log.Log(log.Test).Info("reservation predicates called", zap.Error(err))
			if tc.errorExpected {
				assert.Assert(t, pluginErr != nil, "An error is expected")
			} else {
				assert.NilError(t, pluginErr, "No error expected")
			}
		})
	}
}

func TestPreFilter(t *testing.T) {
	node1 := "node1"
	node2 := "node2"
	node3 := "node3"
	nodes, nodes1, nodes2, nodes3 := make(sets.Set[string]), make(sets.Set[string]), make(sets.Set[string]), make(sets.Set[string])
	nodes.Insert(node1)
	nodes1.Insert(node1)
	nodes1.Insert(node2)
	nodes2.Insert(node1)
	nodes2.Insert(node3)
	nodes3.Insert(node2)

	pod := &v1.Pod{
		Spec: v1.PodSpec{
			NodeName: "foo",
		},
	}
	testCases := []struct {
		name           string
		pod            *v1.Pod
		plugins        []*MockPreFilterPlugin
		feasibleNodes  []string
		skippedPlugins []string
		errorExpected  error
	}{
		{"success", pod,
			[]*MockPreFilterPlugin{
				{name: mockPreFilterPlugin, inj: preFilterInjectedResult{PreFilterResult: &fwk.PreFilterResult{NodeNames: nodes}, PreFilterStatus: int(fwk.Success)}},
				{name: mockPreFilterPlugin + "-skip", inj: preFilterInjectedResult{PreFilterStatus: int(fwk.Skip)}},
			},
			[]string{node1},
			[]string{"mock-prefilter-plugin-skip"}, nil,
		},
		{"intersection of nodes", pod,
			[]*MockPreFilterPlugin{
				{name: mockPreFilterPlugin + "-1", inj: preFilterInjectedResult{PreFilterResult: &fwk.PreFilterResult{NodeNames: nodes1}, PreFilterStatus: int(fwk.Success)}},
				{name: mockPreFilterPlugin + "-2", inj: preFilterInjectedResult{PreFilterResult: &fwk.PreFilterResult{NodeNames: nodes2}, PreFilterStatus: int(fwk.Success)}},
			},
			[]string{node1},
			nil, nil,
		},

		{"disjoint set of nodes", pod,
			[]*MockPreFilterPlugin{
				{name: mockPreFilterPlugin + "-1", inj: preFilterInjectedResult{PreFilterResult: &fwk.PreFilterResult{NodeNames: nodes}, PreFilterStatus: int(fwk.Success)}},
				{name: mockPreFilterPlugin + "-2", inj: preFilterInjectedResult{PreFilterResult: &fwk.PreFilterResult{NodeNames: nodes3}, PreFilterStatus: int(fwk.Success)}},
			},
			[]string{},
			nil, nil,
		},

		{"rejected - unschedulable and unresolvable", pod,
			[]*MockPreFilterPlugin{
				{name: mockPreFilterPlugin, inj: preFilterInjectedResult{PreFilterResult: &fwk.PreFilterResult{}, PreFilterStatus: int(fwk.UnschedulableAndUnresolvable), PreFilterReason: "UnschedulableAndUnresolvable"}},
			},
			[]string{},
			nil, errors.New("UnschedulableAndUnresolvable"),
		},
		{"rejected - unschedulable", pod,
			[]*MockPreFilterPlugin{
				{name: mockPreFilterPlugin, inj: preFilterInjectedResult{PreFilterResult: &fwk.PreFilterResult{}, PreFilterStatus: int(fwk.Unschedulable), PreFilterReason: "Unschedulable"}},
			},
			[]string{},
			nil, errors.New("Unschedulable"),
		},
		{"error", pod,
			[]*MockPreFilterPlugin{
				{name: mockPreFilterPlugin, inj: preFilterInjectedResult{PreFilterResult: &fwk.PreFilterResult{}, PreFilterStatus: int(fwk.Error), PreFilterReason: "PreFilter plugin \"mock-prefilter-plugin\" failed"}},
			},
			[]string{},
			nil, errors.New("PreFilter plugin \"mock-prefilter-plugin\" failed"),
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			r := make(runtime.Registry)
			enabled := make([]apiConfig.Plugin, len(tc.plugins))
			var eps []string
			for i, p := range tc.plugins {
				enabled[i].Name = p.name
				eps = append(eps, p.name)
				if err := r.Register(p.name, func(_ context.Context, _ runtime2.Object, fh fwk.Handle) (fwk.Plugin, error) {
					return p, nil
				}); err != nil {
					t.Fatalf("fail to register PreFilter plugin (%s)", p.Name())
				}
			}
			for _, allocate := range []bool{true, false} {
				ep := enabledPlugins(eps...)
				handle, _ := getFrameworkHandle()
				config, err := prepareConfig(eps)
				assert.NilError(t, err)
				var resPreFilters map[string]bool
				var allocPreFilters map[string]bool
				if allocate {
					allocPreFilters = ep
				} else {
					resPreFilters = ep
				}
				p := newPredicateManagerInternal(handle, r, config, resPreFilters, allocPreFilters, nil, nil, nil, nil)
				feasibleNodes, cycleState, filterErr := p.PreFilter(tc.pod, allocate)
				if tc.skippedPlugins != nil {
					for _, sp := range tc.skippedPlugins {
						assert.Assert(t, cycleState.GetSkipFilterPlugins().Has(sp) == true, nil)
					}
				}
				if tc.feasibleNodes != nil {
					assert.Equal(t, len(tc.feasibleNodes), len(feasibleNodes))
					for _, fn := range tc.feasibleNodes {
						assert.Assert(t, feasibleNodes[fn] != nil, nil)
					}
				}
				if tc.errorExpected != nil {
					assert.Assert(t, filterErr != nil, "error should not be nil")
					assert.Equal(t, filterErr.Error(), tc.errorExpected.Error(), "error should match")
				} else {
					assert.NilError(t, err, filterErr)
				}
			}
		})
	}
}

func TestFilter(t *testing.T) {
	pod := &v1.Pod{
		Spec: v1.PodSpec{
			NodeName: "foo",
		},
	}
	node := &v1.Node{
		ObjectMeta: metav1.ObjectMeta{
			Name: "foo",
		}}
	skip := make(sets.Set[string])
	testCases := []struct {
		name           string
		pod            *v1.Pod
		filterPlugins  []*MockFilterPlugin
		skippedPlugins sets.Set[string]
		errorExpected  error
	}{
		{"success", pod,
			[]*MockFilterPlugin{
				{name: mockFilterPlugin, inj: filterInjectedResult{FilterStatus: int(fwk.Success)}},
			},
			nil, nil,
		},
		{
			"skip", pod,
			[]*MockFilterPlugin{
				// Inject error code so that if not skipped error would be thrown
				{name: mockFilterPlugin + "-skip", inj: filterInjectedResult{FilterStatus: int(fwk.Error)}},
			},
			skip.Insert("mock-filter-plugin-skip"), nil,
		},
		{"rejected - unschedulable and unresolvable", pod,
			[]*MockFilterPlugin{
				{name: mockFilterPlugin, inj: filterInjectedResult{FilterStatus: int(fwk.UnschedulableAndUnresolvable), FilterReason: "UnschedulableAndUnresolvable"}},
			},
			nil, errors.New("UnschedulableAndUnresolvable"),
		},
		{"rejected - unschedulable", pod,
			[]*MockFilterPlugin{
				{name: mockFilterPlugin, inj: filterInjectedResult{FilterStatus: int(fwk.Unschedulable), FilterReason: "Unschedulable"}},
			},
			nil, errors.New("Unschedulable"),
		},
		{"error", pod,
			[]*MockFilterPlugin{
				{name: mockFilterPlugin, inj: filterInjectedResult{FilterStatus: int(fwk.Error), FilterReason: "Filter plugin \"mock-filter-plugin\" failed"}},
			},
			nil, errors.New("filter plugin \"mock-filter-plugin\" failed"),
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			r := make(runtime.Registry)
			enabled := make([]apiConfig.Plugin, len(tc.filterPlugins))
			var eps []string
			for i, p := range tc.filterPlugins {
				enabled[i].Name = p.name
				eps = append(eps, p.name)
				if err := r.Register(p.name, func(_ context.Context, _ runtime2.Object, fh fwk.Handle) (fwk.Plugin, error) {
					return p, nil
				}); err != nil {
					t.Fatalf("fail to register PreFilter plugin (%s)", p.Name())
				}
			}
			for _, allocate := range []bool{true, false} {
				ep := enabledPlugins(eps...)
				handle, _ := getFrameworkHandle()
				config, err := prepareConfig(eps)
				assert.NilError(t, err)
				var resFilters map[string]bool
				var allocFilters map[string]bool
				if allocate {
					allocFilters = ep
				} else {
					resFilters = ep
				}
				p := newPredicateManagerInternal(handle, r, config, nil, nil, resFilters, allocFilters, nil, nil)
				cycleState := framework.NewCycleState()
				if tc.skippedPlugins != nil {
					cycleState.SetSkipFilterPlugins(tc.skippedPlugins)
				}
				nodeInfo := framework.NewNodeInfo()
				nodeInfo.SetNode(node)
				pluginErr := p.Filter(tc.pod, nodeInfo, cycleState, allocate)
				if tc.errorExpected != nil {
					assert.Assert(t, pluginErr != nil, "error should not be nil")
				} else {
					assert.NilError(t, pluginErr, "error should be nil")
				}
			}
		})
	}
}

func TestPreemptionFilter(t *testing.T) {
	pod := &v1.Pod{
		Spec: v1.PodSpec{
			NodeName: "foo",
		},
	}
	node := &v1.Node{
		ObjectMeta: metav1.ObjectMeta{
			Name: "foo",
		}}
	skip := make(sets.Set[string])
	testCases := []struct {
		name           string
		pod            *v1.Pod
		filterPlugins  []*MockFilterPlugin
		skippedPlugins sets.Set[string]
		errorExpected  error
	}{
		{"success", pod,
			[]*MockFilterPlugin{
				{name: mockFilterPlugin, inj: filterInjectedResult{FilterStatus: int(fwk.Success)}},
			},
			nil, nil,
		},
		{
			"skip", pod,
			[]*MockFilterPlugin{
				// Inject error code so that if not skipped error would be thrown
				{name: mockFilterPlugin + "-skip", inj: filterInjectedResult{FilterStatus: int(fwk.Error)}},
			},
			skip.Insert("mock-filter-plugin-skip"), nil,
		},
		{"rejected - unschedulable and unresolvable", pod,
			[]*MockFilterPlugin{
				{name: mockFilterPlugin, inj: filterInjectedResult{FilterStatus: int(fwk.UnschedulableAndUnresolvable)}},
			},
			nil, errors.New("UnschedulableAndUnresolvable"),
		},
		{"rejected - unschedulable", pod,
			[]*MockFilterPlugin{
				{name: mockFilterPlugin, inj: filterInjectedResult{FilterStatus: int(fwk.Unschedulable)}},
			},
			nil, errors.New("unschedulable"),
		},
		{"error", pod,
			[]*MockFilterPlugin{
				{name: mockFilterPlugin, inj: filterInjectedResult{FilterStatus: int(fwk.Error)}},
			},
			nil, errors.New("error"),
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			r := make(runtime.Registry)
			enabled := make([]apiConfig.Plugin, len(tc.filterPlugins))
			var eps []string
			for i, p := range tc.filterPlugins {
				enabled[i].Name = p.name
				eps = append(eps, p.name)
				if err := r.Register(p.name, func(_ context.Context, _ runtime2.Object, fh fwk.Handle) (fwk.Plugin, error) {
					return p, nil
				}); err != nil {
					t.Fatalf("fail to register PreFilter plugin (%s)", p.Name())
				}
			}
			ep := enabledPlugins(eps...)
			handle, _ := getFrameworkHandle()
			config, err := prepareConfig(eps)
			assert.NilError(t, err)
			p := newPredicateManagerInternal(handle, r, config, nil, nil, nil, ep, nil, nil)
			cycleState := framework.NewCycleState()
			if tc.skippedPlugins != nil {
				cycleState.SetSkipFilterPlugins(tc.skippedPlugins)
			}
			nodeInfo := framework.NewNodeInfo()
			nodeInfo.SetNode(node)

			victims := []*v1.Pod{
				newResourcePod(framework.Resource{MilliCPU: 100, Memory: 1000000}),
			}
			victims[0].Name = "pod0"
			idx, pluginErrors := p.PreemptionFilter(tc.pod, nodeInfo, cycleState, victims, 0)
			if tc.errorExpected != nil {
				assert.Equal(t, idx, -1)
				assert.Assert(t, len(pluginErrors) >= 1, "atleast one plugin should have failed")
			} else {
				assert.Equal(t, idx, 0)
				assert.Equal(t, len(pluginErrors), 0)
			}
		})
	}
}

func TestReservePluginReserve(t *testing.T) {
	pod := &v1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "foo",
			Namespace: "test",
		},
		Spec: v1.PodSpec{
			NodeName: "foo",
		},
	}
	nodeName := "reserve-node"
	testCases := []struct {
		name           string
		pod            *v1.Pod
		reservePlugins []*MockReservePlugin
		errorExpected  error
	}{
		{"success", pod,
			[]*MockReservePlugin{
				{name: mockReservePlugin, inj: reserveInjectedResult{ReserveStatus: int(fwk.Success)}},
			}, nil,
		},
		{"error", pod,
			[]*MockReservePlugin{
				{name: mockReservePlugin, inj: reserveInjectedResult{ReserveStatus: int(fwk.Error), ReserveReason: "Reserve plugin \"mock-reserve-plugin\" failed"}},
			}, errors.New("reserve plugin \"mock-reserve-plugin\" failed"),
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			r := make(runtime.Registry)
			enabled := make([]apiConfig.Plugin, len(tc.reservePlugins))
			var eps []string
			for i, p := range tc.reservePlugins {
				enabled[i].Name = p.name
				eps = append(eps, p.name)
				if err := r.Register(p.name, func(_ context.Context, _ runtime2.Object, fh fwk.Handle) (fwk.Plugin, error) {
					return p, nil
				}); err != nil {
					t.Fatalf("fail to register Reserve plugin (%s)", p.Name())
				}
			}
			ep := enabledPlugins(eps...)
			handle, _ := getFrameworkHandle()
			config, err := prepareConfig(eps)
			assert.NilError(t, err)
			p := newPredicateManagerInternal(handle, r, config, nil, nil, nil, nil, ep, nil)
			cycleState := framework.NewCycleState()
			pluginErr := p.Reserve(tc.pod, cycleState, nodeName)
			read, err := cycleState.Read("mock-reserve")
			if err != nil {
				t.Fatalf("fail to read mock-reserve state data")
			}
			s, ok := read.(*MockReserveStateData)
			assert.Assert(t, ok)
			assert.Equal(t, s.counter, 1, "invalid counter, reserve of reserve plugin not even called")
			assert.Equal(t, s.nodeName, nodeName, "reserve should get the node name")
			if tc.errorExpected != nil {
				assert.Assert(t, pluginErr != nil, "error should not be nil")
			} else {
				assert.NilError(t, pluginErr, "error should be nil")
			}
		})
	}
}

func TestPreBindPlugin(t *testing.T) {
	pod := &v1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "foo",
			Namespace: "test",
		},
		Spec: v1.PodSpec{
			NodeName: "foo",
		},
	}
	nodeName := "reserve-node"
	testCases := []struct {
		name           string
		pod            *v1.Pod
		preBindPlugins []*MockPreBindPlugin
		errorExpected  error
	}{
		{"success", pod,
			[]*MockPreBindPlugin{
				{name: mockPreBindPlugin, inj: preBindInjectedResult{PreBindStatus: int(fwk.Success)}},
			}, nil,
		},
		{"error", pod,
			[]*MockPreBindPlugin{
				{name: mockPreBindPlugin, inj: preBindInjectedResult{PreBindStatus: int(fwk.Error), PreBindReason: "PreBind plugin \"mock-prebind-plugin\" failed"}},
			}, errors.New("PreBind plugin \"mock-prebind-plugin\" failed"),
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			r := make(runtime.Registry)
			var eps []string
			resPlugins := []*MockReservePlugin{
				{name: mockReservePlugin, inj: reserveInjectedResult{ReserveStatus: int(fwk.Success)}}}
			for _, rp := range resPlugins {
				eps = append(eps, rp.name)
				if err := r.Register(rp.name, func(_ context.Context, _ runtime2.Object, fh fwk.Handle) (fwk.Plugin, error) {
					return rp, nil
				}); err != nil {
					t.Fatalf("fail to register Reserve plugin (%s)", rp.Name())
				}
			}
			for _, p := range tc.preBindPlugins {
				eps = append(eps, p.name)
				if err := r.Register(p.name, func(_ context.Context, _ runtime2.Object, fh fwk.Handle) (fwk.Plugin, error) {
					return p, nil
				}); err != nil {
					t.Fatalf("fail to register Reserve plugin (%s)", p.Name())
				}
			}
			ep := enabledPlugins(eps...)
			handle, _ := getFrameworkHandle()
			config, err := prepareConfig(eps)
			assert.NilError(t, err)
			p := newPredicateManagerInternal(handle, r, config, nil, nil, nil, nil, ep, ep)
			cycleState := framework.NewCycleState()
			reservePluginErr := p.Reserve(tc.pod, cycleState, nodeName)
			assert.NilError(t, reservePluginErr)
			read, err := cycleState.Read("mock-reserve")
			if err != nil {
				t.Fatalf("fail to read mock-reserve state data")
			}
			s, ok := read.(*MockReserveStateData)
			assert.Assert(t, ok)
			assert.Equal(t, s.counter, 1, "invalid counter, reserve of reserve plugin not even called")
			pluginErr := p.PreBind(tc.pod, cycleState, nodeName)
			read, err = cycleState.Read("mock-prebind")
			assert.NilError(t, err, "fail to read mock-prebind state data")
			s, ok = read.(*MockReserveStateData)
			assert.Assert(t, ok)
			assert.Equal(t, s.nodeName, nodeName, "prebind should get the node name")
			if tc.errorExpected != nil {
				assert.Assert(t, pluginErr != nil, "error should not be nil")
				p.Unreserve(tc.pod, cycleState, nodeName)
				read, err = cycleState.Read("mock-reserve")
				if err != nil {
					t.Fatalf("fail to read mock-reserve state data")
				}
				s, ok = read.(*MockReserveStateData)
				if !ok {
					t.Fatalf("fail to read mock-reserve state data")
				}
				assert.Equal(t, s.counter, 0, "invalid counter, unreserve of reserve plugin not even called")
				assert.Equal(t, s.nodeName, nodeName, "unreserve should get the node name")
			} else {
				assert.NilError(t, pluginErr, "error should be nil")
			}
		})
	}
}

func prepareConfig(plugins []string) (*apiConfig.KubeSchedulerConfiguration, error) {
	var ep []apiConfig.Plugin
	cfg := apiConfig.KubeSchedulerConfiguration{}
	if len(plugins) > 0 {
		for _, pl := range plugins {
			ep = append(ep, apiConfig.Plugin{Name: pl})
		}
		cfg.Profiles = []apiConfig.KubeSchedulerProfile{
			{
				SchedulerName: "default-scheduler",
				Plugins: &apiConfig.Plugins{
					MultiPoint: apiConfig.PluginSet{
						Enabled: ep,
					},
				},
			},
		}
	}
	return &cfg, nil
}

func enabledPlugins(name ...string) map[string]bool {
	pm := make(map[string]bool)
	for _, k := range name {
		pm[k] = true
	}
	return pm
}

func getFrameworkHandle() (fwk.Handle, *test.SharedListerMock) {
	clientSet := support.ClientSet()
	si := support.InformerFactory(clientSet)
	lister := support.Lister()
	handle := support.NewFrameworkHandle(lister, si, clientSet, test.NewCSIManagerMock(client.NewMockedAPIProvider(false).GetAPIs().CSINodeInformer.Lister()), support.SharedDRAManager())
	return handle, lister
}

var _ fwk.SharedLister = test.NewSharedListerMock()
var _ fwk.NodeInfoLister = test.NewNodeInfoListerMock()
var _ fwk.StorageInfoLister = test.NewStorageInfoListerMock()
