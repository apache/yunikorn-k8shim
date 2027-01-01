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
	stdctx "context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"gotest.tools/v3/assert"
	v1 "k8s.io/api/core/v1"
	apiresourcev1 "k8s.io/api/resource/v1"
	schedulingv1 "k8s.io/api/scheduling/v1"
	storagev1 "k8s.io/api/storage/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	apis "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/apiserver/pkg/util/feature"
	"k8s.io/client-go/informers"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
	"k8s.io/client-go/tools/cache"
	k8sEvents "k8s.io/client-go/tools/events"
	storagehelpers "k8s.io/component-helpers/storage/volume"
	"k8s.io/klog/v2"
	"k8s.io/kubernetes/pkg/features"
	"k8s.io/kubernetes/pkg/scheduler/framework"
	schedfeature "k8s.io/kubernetes/pkg/scheduler/framework/plugins/feature"
	"k8s.io/kubernetes/pkg/scheduler/framework/plugins/volumebinding"

	"github.com/apache/yunikorn-k8shim/pkg/cache/external"
	"github.com/apache/yunikorn-k8shim/pkg/client"
	"github.com/apache/yunikorn-k8shim/pkg/common/constants"
	"github.com/apache/yunikorn-k8shim/pkg/common/events"
	"github.com/apache/yunikorn-k8shim/pkg/common/test"
	"github.com/apache/yunikorn-k8shim/pkg/common/utils"
	"github.com/apache/yunikorn-k8shim/pkg/dispatcher"
	"github.com/apache/yunikorn-k8shim/pkg/log"
	"github.com/apache/yunikorn-k8shim/pkg/plugin/predicates"
	siCommon "github.com/apache/yunikorn-scheduler-interface/lib/go/common"
	"github.com/apache/yunikorn-scheduler-interface/lib/go/si"
)

const (
	Host1 = "host0001"
	Host2 = "host0002"

	appID1             = "app00001"
	appID2             = "app00002"
	appID3             = "app00003"
	appID4             = "app00004"
	appID5             = "app00005"
	non_existing_appID = "app-none-exist"

	uid1 = "uid_0001"
	uid2 = "uid_0002"
	uid3 = "uid_0003"
	uid4 = "uid_0004"
	uid5 = "uid_0005"
	uid0 = "uid_0000"

	pod1UID     = "task00001"
	pod2UID     = "task00002"
	taskUID1    = "task00001"
	taskUID2    = "task00002"
	taskUID3    = "task00003"
	taskUID4    = "task00004"
	taskUnknown = "non_existing_taskID"

	podName1       = "pod1"
	podName2       = "pod2"
	podName3       = "pod3"
	podName4       = "pod4"
	podForeignName = "foreign-1"
	podForeignUID  = "UUID-foreign-1"
	podNamespace   = "yk"

	nodeName1    = "node1"
	nodeName2    = "node2"
	fakeNodeName = "fake-node"

	queueNameA       = "root.a"
	queueNameB       = "root.b"
	queueNameC       = "root.c"
	queueNameUnknown = "root.other"

	testUser = "test-user"
)

var (
	testGroups = []string{"dev", yunikorn}
)

func initContextForTest() *Context {
	ctx, _ := initContextAndAPIProviderForTest()
	return ctx
}

func initContextAndAPIProviderForTest() (*Context, *client.MockedAPIProvider) {
	apis := client.NewMockedAPIProvider(false)
	context := NewContext(apis)
	return context, apis
}

func initContextWithMockedPredicateManager(apis *client.MockedAPIProvider, pm predicates.PredicateManager, cache *external.SchedulerCache) (*Context, *client.MockedAPIProvider) {
	context := NewContext(apis)
	context.predManager = pm
	context.schedulerCache = cache
	return context, apis
}

func setVolumeBinder(ctx *Context, binder volumebinding.SchedulerVolumeBinder) {
	mockedAPI := ctx.apiProvider.(*client.MockedAPIProvider) //nolint:errcheck
	mockedAPI.SetVolumeBinder(binder)
}

func newPodHelper(name, namespace, podUID, nodeName string, appID string, podPhase v1.PodPhase) *v1.Pod {
	return &v1.Pod{
		TypeMeta: apis.TypeMeta{
			Kind:       kindPod,
			APIVersion: "v1",
		},
		ObjectMeta: apis.ObjectMeta{
			Name:      name,
			Namespace: namespace,
			UID:       types.UID(podUID),
			Labels:    map[string]string{constants.LabelApplicationID: appID},
		},
		Spec: v1.PodSpec{
			NodeName:      nodeName,
			SchedulerName: constants.SchedulerName,
		},
		Status: v1.PodStatus{
			Phase: podPhase,
		},
	}
}

func TestAddNodes(t *testing.T) {
	ctx, apiProvider := initContextAndAPIProviderForTest()
	dispatcher.Start()
	defer dispatcher.UnregisterAllEventHandlers()
	defer dispatcher.Stop()

	apiProvider.MockSchedulerAPIUpdateNodeFn(func(request *si.NodeRequest) error {
		for _, node := range request.Nodes {
			dispatcher.Dispatch(CachedSchedulerNodeEvent{
				NodeID: node.NodeID,
				Event:  NodeAccepted,
			})
		}
		return nil
	})

	node := v1.Node{
		ObjectMeta: apis.ObjectMeta{
			Name:      Host1,
			Namespace: Default,
			UID:       uid1,
		},
	}

	ctx.addNode(&node)

	assert.Equal(t, true, ctx.schedulerCache.GetNode(Host1) != nil)
}

func TestUpdateNodes(t *testing.T) {
	ctx, apiProvider := initContextAndAPIProviderForTest()
	dispatcher.Start()
	defer dispatcher.UnregisterAllEventHandlers()
	defer dispatcher.Stop()

	var lastRequest *si.NodeRequest
	apiProvider.MockSchedulerAPIUpdateNodeFn(func(request *si.NodeRequest) error {
		lastRequest = request
		for _, node := range request.Nodes {
			dispatcher.Dispatch(CachedSchedulerNodeEvent{
				NodeID: node.NodeID,
				Event:  NodeAccepted,
			})
		}
		return nil
	})

	oldNodeResource := make(map[v1.ResourceName]resource.Quantity)
	oldNodeResource["memory"] = *resource.NewQuantity(1024*1000*1000, resource.DecimalSI)
	oldNodeResource["cpu"] = *resource.NewQuantity(2, resource.DecimalSI)
	oldNode := v1.Node{
		ObjectMeta: apis.ObjectMeta{
			Name:      Host1,
			Namespace: Default,
			UID:       uid1,
		},
		Status: v1.NodeStatus{
			Allocatable: oldNodeResource,
		},
	}

	newNodeResource := make(map[v1.ResourceName]resource.Quantity)
	newNodeResource["memory"] = *resource.NewQuantity(2048*1000*1000, resource.DecimalSI)
	newNodeResource["cpu"] = *resource.NewQuantity(4, resource.DecimalSI)
	newNode := v1.Node{
		ObjectMeta: apis.ObjectMeta{
			Name:      Host1,
			Namespace: Default,
			UID:       uid1,
		},
		Status: v1.NodeStatus{
			Allocatable: newNodeResource,
		},
	}

	ctx.addNode(&oldNode)
	lastRequest = nil
	ctx.updateNode(&oldNode, &newNode)

	assert.Assert(t, lastRequest != nil, "capacity change was not sent to the core")
	assert.Equal(t, len(lastRequest.Nodes), 1)
	updated := lastRequest.Nodes[0]
	assert.Equal(t, updated.NodeID, Host1)
	assert.Equal(t, updated.Action, si.NodeInfo_UPDATE)
	assert.Equal(t, updated.SchedulableResource.Resources[siCommon.Memory].Value, int64(2048*1000*1000))
	assert.Equal(t, updated.SchedulableResource.Resources[siCommon.CPU].Value, int64(4000))
}

func TestAddCordonedNodeDoesNotEnable(t *testing.T) {
	ctx, apiProvider := initContextAndAPIProviderForTest()
	dispatcher.Start()
	defer dispatcher.UnregisterAllEventHandlers()
	defer dispatcher.Stop()

	actions := make([]si.NodeInfo_ActionFromRM, 0)
	apiProvider.MockSchedulerAPIUpdateNodeFn(func(request *si.NodeRequest) error {
		for _, node := range request.Nodes {
			actions = append(actions, node.Action)
			if node.Action == si.NodeInfo_CREATE_DRAIN {
				dispatcher.Dispatch(CachedSchedulerNodeEvent{
					NodeID: node.NodeID,
					Event:  NodeAccepted,
				})
			}
		}
		return nil
	})

	node := v1.Node{
		ObjectMeta: apis.ObjectMeta{
			Name:      Host1,
			Namespace: Default,
			UID:       uid1,
		},
		Spec: v1.NodeSpec{
			Unschedulable: true,
		},
	}

	ctx.addNode(&node)

	assert.Equal(t, len(actions), 1)
	assert.Equal(t, actions[0], si.NodeInfo_CREATE_DRAIN)
}

func TestRegisterNodesIgnoresEventOfOtherNode(t *testing.T) {
	ctx, apiProvider := initContextAndAPIProviderForTest()
	dispatcher.Start()
	defer dispatcher.UnregisterAllEventHandlers()
	defer dispatcher.Stop()

	apiProvider.MockSchedulerAPIUpdateNodeFn(func(request *si.NodeRequest) error {
		// the handler is registered before this call and events are handled in order, so
		// the event of the other node is always handled while the registration is waiting
		dispatcher.Dispatch(CachedSchedulerNodeEvent{
			NodeID: Host2,
			Event:  NodeRejected,
		})
		for _, node := range request.Nodes {
			dispatcher.Dispatch(CachedSchedulerNodeEvent{
				NodeID: node.NodeID,
				Event:  NodeAccepted,
			})
		}
		return nil
	})

	node := v1.Node{
		ObjectMeta: apis.ObjectMeta{
			Name:      Host1,
			Namespace: Default,
			UID:       uid1,
		},
	}

	acceptedNodes, err := ctx.RegisterNodes([]*v1.Node{&node})
	assert.NilError(t, err)
	assert.Equal(t, len(acceptedNodes), 1)
	assert.Equal(t, acceptedNodes[0].Name, Host1)
}

func TestUpdateNodeSchedulability(t *testing.T) {
	ctx, apiProvider := initContextAndAPIProviderForTest()
	dispatcher.Start()
	defer dispatcher.UnregisterAllEventHandlers()
	defer dispatcher.Stop()

	actions := make([]si.NodeInfo_ActionFromRM, 0)
	apiProvider.MockSchedulerAPIUpdateNodeFn(func(request *si.NodeRequest) error {
		for _, node := range request.Nodes {
			actions = append(actions, node.Action)
			if node.Action == si.NodeInfo_CREATE_DRAIN {
				dispatcher.Dispatch(CachedSchedulerNodeEvent{
					NodeID: node.NodeID,
					Event:  NodeAccepted,
				})
			}
		}
		return nil
	})

	node := v1.Node{
		ObjectMeta: apis.ObjectMeta{
			Name:      Host1,
			Namespace: Default,
			UID:       uid1,
		},
	}

	ctx.addNode(&node)
	assert.Equal(t, len(actions), 2)
	assert.Equal(t, actions[0], si.NodeInfo_CREATE_DRAIN)
	assert.Equal(t, actions[1], si.NodeInfo_DRAIN_TO_SCHEDULABLE)

	cordoned := node.DeepCopy()
	cordoned.Spec.Unschedulable = true
	ctx.updateNode(&node, cordoned)
	assert.Equal(t, len(actions), 3)
	assert.Equal(t, actions[2], si.NodeInfo_DRAIN_NODE)

	cordonedCopy := cordoned.DeepCopy()
	ctx.updateNode(cordoned, cordonedCopy)
	assert.Equal(t, len(actions), 3)

	uncordoned := cordoned.DeepCopy()
	uncordoned.Spec.Unschedulable = false
	ctx.updateNode(cordoned, uncordoned)
	assert.Equal(t, len(actions), 4)
	assert.Equal(t, actions[3], si.NodeInfo_DRAIN_TO_SCHEDULABLE)
}

func TestFilterSchedulableNodes(t *testing.T) {
	node1 := &v1.Node{
		ObjectMeta: apis.ObjectMeta{Name: Host1},
	}
	node2 := &v1.Node{
		ObjectMeta: apis.ObjectMeta{Name: Host2},
		Spec: v1.NodeSpec{
			Unschedulable: true,
		},
	}

	nodes := filterSchedulableNodes([]*v1.Node{node1, nil, node2})

	assert.Equal(t, len(nodes), 1)
	assert.Equal(t, nodes[0].Name, Host1)
}

func TestDeleteNodes(t *testing.T) {
	ctx, apiProvider := initContextAndAPIProviderForTest()
	dispatcher.Start()
	defer dispatcher.UnregisterAllEventHandlers()
	defer dispatcher.Stop()

	apiProvider.MockSchedulerAPIUpdateNodeFn(func(request *si.NodeRequest) error {
		for _, node := range request.Nodes {
			dispatcher.Dispatch(CachedSchedulerNodeEvent{
				NodeID: node.NodeID,
				Event:  NodeAccepted,
			})
		}
		return nil
	})

	node := v1.Node{
		ObjectMeta: apis.ObjectMeta{
			Name:      Host1,
			Namespace: Default,
			UID:       uid1,
		},
	}

	ctx.addNode(&node)
	assert.Equal(t, true, ctx.schedulerCache.GetNode(Host1) != nil)

	ctx.deleteNode(&node)
	assert.Equal(t, true, ctx.schedulerCache.GetNode(Host1) == nil)

	ctx.addNode(&node)
	assert.Equal(t, true, ctx.schedulerCache.GetNode(Host1) != nil)

	ctx.deleteNode(cache.DeletedFinalStateUnknown{Key: uid1, Obj: &node})
	assert.Equal(t, true, ctx.schedulerCache.GetNode(Host1) == nil)
}

func TestAddApplications(t *testing.T) {
	context := initContextForTest()

	// add a new application
	context.AddApplication(&AddApplicationRequest{
		Metadata: ApplicationMetadata{
			ApplicationID: appID1,
			QueueName:     queueNameA,
			User:          testUser,
			Tags:          nil,
		},
	})
	assert.Equal(t, len(context.applications), 1)
	assert.Assert(t, context.applications[appID1] != nil)
	assert.Equal(t, context.applications[appID1].GetApplicationState(), ApplicationStates().New)
	assert.Equal(t, len(context.applications[appID1].GetPendingTasks()), 0)

	// add an app but app already exists
	app := context.AddApplication(&AddApplicationRequest{
		Metadata: ApplicationMetadata{
			ApplicationID: appID1,
			QueueName:     queueNameUnknown,
			User:          testUser,
			Tags:          nil,
		},
	})

	assert.Assert(t, app != nil)
	assert.Equal(t, app.GetQueue(), queueNameA)
}

func TestGetApplication(t *testing.T) {
	context := initContextForTest()
	context.AddApplication(&AddApplicationRequest{
		Metadata: ApplicationMetadata{
			ApplicationID: appID1,
			QueueName:     queueNameA,
			User:          testUser,
			Tags:          nil,
		},
	})
	context.AddApplication(&AddApplicationRequest{
		Metadata: ApplicationMetadata{
			ApplicationID: appID2,
			QueueName:     queueNameB,
			User:          testUser,
			Tags:          nil,
		},
	})

	app := context.GetApplication(appID1)
	assert.Assert(t, app != nil)
	assert.Equal(t, app.GetApplicationID(), appID1)
	assert.Equal(t, app.GetQueue(), queueNameA)
	assert.Equal(t, app.GetUser(), testUser)

	app = context.GetApplication(appID2)
	assert.Assert(t, app != nil)
	assert.Equal(t, app.GetApplicationID(), appID2)
	assert.Equal(t, app.GetQueue(), queueNameB)
	assert.Equal(t, app.GetUser(), testUser)

	// get a non-exist application
	app = context.GetApplication(non_existing_appID)
	assert.Assert(t, app == nil)
}

func TestRemoveApplication(t *testing.T) {
	context := initContextForTest()
	app1 := NewApplication(appID1, queueNameA, testUser, testGroups, map[string]string{}, newMockSchedulerAPI())
	app2 := NewApplication(appID2, queueNameB, testUser, testGroups, map[string]string{}, newMockSchedulerAPI())
	context.applications[appID1] = app1
	context.applications[appID2] = app2
	assert.Equal(t, len(context.applications), 2)

	// remove non-exist app
	context.RemoveApplication(appID3)
	assert.Equal(t, len(context.applications), 2)

	// remove app1
	context.RemoveApplication(appID1)
	assert.Equal(t, len(context.applications), 1)
	_, ok := context.applications[appID1]
	assert.Equal(t, ok, false)

	// remove app2
	context.RemoveApplication(appID2)
	assert.Equal(t, len(context.applications), 0)
	_, ok = context.applications[appID2]
	assert.Equal(t, ok, false)
}

func TestRemoveFailedApplication(t *testing.T) {
	tests := []struct {
		name        string
		notFailed   bool
		firstDone   bool
		latePod     string
		wantRemoved bool
		wantReAdded bool
	}{
		{name: "application not failed, all tasks terminated", notFailed: true, firstDone: true},
		{name: "task the application failed with is active"},
		{name: "all tasks terminated", firstDone: true, wantRemoved: true},
		{name: "late pod, task the application failed with is active", latePod: "active"},
		{name: "late pod", firstDone: true, latePod: "active", wantRemoved: true, wantReAdded: true},
		{name: "late pod deleted", firstDone: true, latePod: "deleted", wantRemoved: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			context := initContextForTest()
			context.RemoveFailedApplication(appID1)

			context.AddPod(newPodHelper(podName1, namespace, pod1UID, "", appID1, v1.PodPending))
			app := context.GetApplication(appID1)
			assert.Assert(t, app != nil)
			if tt.notFailed {
				app.SetState(ApplicationStates().Running)
			} else {
				app.SetState(ApplicationStates().Failed)
			}
			if tt.firstDone {
				app.GetTask(pod1UID).sm.SetState(TaskStates().Completed)
			}
			late := newPodHelper(podName2, namespace, pod2UID, "", appID1, v1.PodPending)
			if tt.latePod != "" {
				context.AddPod(late)
			}
			if tt.latePod == "deleted" {
				// no dispatcher: the task stays active, like a completion not yet handled
				context.DeletePod(late)
			}

			context.RemoveFailedApplication(appID1)

			current := context.GetApplication(appID1)
			switch {
			case !tt.wantRemoved:
				assert.Equal(t, current, app)
			case !tt.wantReAdded:
				assert.Assert(t, current == nil)
			default:
				assert.Assert(t, current != nil && current != app)
				assert.Equal(t, current.GetApplicationState(), ApplicationStates().New)
				assert.Assert(t, current.GetTask(pod1UID) == nil)
				task := current.GetTask(pod2UID)
				assert.Assert(t, task != nil)
				assert.Equal(t, task.GetTaskState(), TaskStates().New)
				assert.Assert(t, !task.addedAfterAppFailed)
			}
		})
	}
}

func TestAddPod(t *testing.T) {
	context := initContextForTest()

	pod1 := &v1.Pod{
		TypeMeta: apis.TypeMeta{
			Kind:       kindPod,
			APIVersion: "v1",
		},
		ObjectMeta: apis.ObjectMeta{
			Name: appID1,
			UID:  uid1,
			Annotations: map[string]string{
				constants.AnnotationApplicationID: appID1,
			},
		},
		Spec: v1.PodSpec{SchedulerName: yunikorn},
	}
	pod2 := &v1.Pod{
		TypeMeta: apis.TypeMeta{
			Kind:       kindPod,
			APIVersion: "v1",
		},
		ObjectMeta: apis.ObjectMeta{
			Name: appID2,
			UID:  uid2,
			Annotations: map[string]string{
				constants.AnnotationApplicationID: appID2,
			},
		},
		Spec: v1.PodSpec{SchedulerName: yunikorn},
		Status: v1.PodStatus{
			Phase: v1.PodSucceeded,
		},
	}

	context.AddPod(nil)  // no-op, but should not crash
	context.AddPod(pod1) // should be added
	context.AddPod(pod2) // should skip as pod is terminated

	pod := context.schedulerCache.GetPod(uid1)
	assert.Check(t, pod != nil, "active pod was not added")
	pod = context.schedulerCache.GetPod(uid2)
	assert.Check(t, pod == nil, "terminated pod was added")
}

func TestAddForeignPod(t *testing.T) {
	context := initContextForTest()
	foreign := &v1.Pod{
		TypeMeta: apis.TypeMeta{
			Kind:       kindPod,
			APIVersion: "v1",
		},
		ObjectMeta: apis.ObjectMeta{
			Name: appID1,
			UID:  podForeignUID,
		},
		Spec: v1.PodSpec{
			SchedulerName: Default,
		},
	}
	context.AddPod(foreign)
	pod := context.schedulerCache.GetPod(podForeignUID)
	assert.Assert(t, pod == nil, "unassigned foreign pod was added")
	foreign.Spec.NodeName = fakeNodeName
	context.AddPod(foreign)
	pod = context.schedulerCache.GetPod(podForeignUID)
	assert.Assert(t, pod != nil, "assigned foreign pod not added")
}

func TestUpdatePod(t *testing.T) {
	context := initContextForTest()

	pod1 := &v1.Pod{
		TypeMeta: apis.TypeMeta{
			Kind:       kindPod,
			APIVersion: "v1",
		},
		ObjectMeta: apis.ObjectMeta{
			Name: appID1,
			UID:  uid1,
			Annotations: map[string]string{
				constants.AnnotationApplicationID: appID1,
				"test.state":                      "new",
			},
		},
		Spec: v1.PodSpec{SchedulerName: yunikorn},
	}
	pod2 := &v1.Pod{
		TypeMeta: apis.TypeMeta{
			Kind:       kindPod,
			APIVersion: "v1",
		},
		ObjectMeta: apis.ObjectMeta{
			Name: appID1,
			UID:  uid1,
			Annotations: map[string]string{
				constants.AnnotationApplicationID: appID1,
				"test.state":                      "updated",
			},
		},
		Spec: v1.PodSpec{SchedulerName: yunikorn},
	}
	pod3 := &v1.Pod{
		TypeMeta: apis.TypeMeta{
			Kind:       kindPod,
			APIVersion: "v1",
		},
		ObjectMeta: apis.ObjectMeta{
			Name: appID1,
			UID:  uid1,
			Annotations: map[string]string{
				constants.AnnotationApplicationID: appID1,
				"test.state":                      "updated",
			},
		},
		Spec: v1.PodSpec{SchedulerName: yunikorn},
		Status: v1.PodStatus{
			Phase: v1.PodSucceeded,
		},
	}

	// these should not fail, but are no-ops
	context.UpdatePod(nil, nil)
	context.UpdatePod(pod1, nil)
	context.UpdatePod(&v1.Node{}, pod1)
	podFromCache := context.schedulerCache.GetPod(uid1)
	assert.Check(t, podFromCache == nil, "pod from cache should have been nil")

	// simulated AddPod call
	context.UpdatePod(nil, pod1)
	pod := context.schedulerCache.GetPod(uid1)
	assert.Assert(t, pod != nil, "pod1 is not present after adding")

	// ensure a non-terminated pod is updated
	context.UpdatePod(pod1, pod2)
	found := context.schedulerCache.GetPod(uid1)
	if assert.Check(t, found != nil, "pod not found after update") {
		assert.Check(t, found.GetAnnotations()["test.state"] == "updated", "pod state not updated")
	}
	// ensure a terminated pod is removed
	context.UpdatePod(pod1, pod3)
	pod = context.schedulerCache.GetPod(uid1)
	assert.Check(t, pod == nil, "pod still found after termination")
	app := context.getApplication(appID1)
	// ensure that an updated pod is updated inside the Task
	task := app.GetTask(uid1)
	assert.Assert(t, task.GetTaskPod() == pod3, "task pod has not been updated")
}

func TestUpdateSchedulingGates(t *testing.T) {
	context := initContextForTest()

	// scheduling gated pod
	recorder := k8sEvents.NewFakeRecorder(1024)
	events.SetRecorder(recorder)
	defer events.SetRecorder(events.NewMockedRecorder())
	pod4 := &v1.Pod{
		TypeMeta: apis.TypeMeta{
			Kind:       kindPod,
			APIVersion: "v1",
		},
		ObjectMeta: apis.ObjectMeta{
			Name: appID2,
			UID:  uid2,
			Annotations: map[string]string{
				constants.AnnotationApplicationID: appID2,
			},
		},
		Spec: v1.PodSpec{
			SchedulerName: yunikorn,
			SchedulingGates: []v1.PodSchedulingGate{
				{Name: "gate1"},
				{Name: "gate2"},
			},
		},
		Status: v1.PodStatus{
			Phase: v1.PodPending,
		},
	}
	context.UpdatePod(nil, pod4)
	// check that the event has been published
	select {
	case event := <-recorder.Events:
		assert.Assert(t, strings.Contains(event, "waiting for scheduling gates: gate1,gate2"), "unexpected k8s event received for gated pod: %s", event)
	default:
		t.Error("no k8s event received for gated pod")
	}
	assert.Assert(t, context.schedulerCache.GetPod(uid2) != nil, "pod was not found in scheduler cache")
	assert.Assert(t, context.getApplication(appID2) == nil, "application was created")
	pod5 := pod4.DeepCopy()
	pod5.Spec.SchedulingGates = []v1.PodSchedulingGate{{Name: "gate1"}} // remove a single gate
	context.UpdatePod(pod4, pod5)
	// no events expected
	select {
	case event := <-recorder.Events:
		t.Errorf("no k8s event expected, got: %s", event)
	default:
	}
	pod5Cache := context.schedulerCache.GetPod(uid2)
	assert.Assert(t, pod5Cache != nil, "pod was removed from the scheduler cache")
	assert.Assert(t, context.getApplication(appID2) == nil, "application was created unexpectedly")
	assert.Equal(t, 1, len(pod5Cache.Spec.SchedulingGates), "pod was not updated properly in the cache")
	pod6 := pod5.DeepCopy()
	pod6.Spec.SchedulingGates = nil // remove remaining gate
	context.UpdatePod(pod5, pod6)
	// no events expected
	select {
	case event := <-recorder.Events:
		t.Errorf("no k8s event expected, got: %s", event)
	default:
	}
	pod6Cache := context.schedulerCache.GetPod(uid2)
	assert.Assert(t, pod6Cache != nil, "pod was removed from the scheduler cache")
	assert.Equal(t, 0, len(pod6Cache.Spec.SchedulingGates), "pod was not updated properly in the cache")
	assert.Assert(t, context.getApplication(appID2) != nil, "application was not created")
	assert.Assert(t, context.getTask(appID2, uid2) != nil, "task was not created")
}

func TestDeletePod(t *testing.T) {
	context := initContextForTest()

	pod1 := &v1.Pod{
		TypeMeta: apis.TypeMeta{
			Kind:       kindPod,
			APIVersion: "v1",
		},
		ObjectMeta: apis.ObjectMeta{
			Name: appID1,
			UID:  uid1,
			Annotations: map[string]string{
				constants.AnnotationApplicationID: appID1,
			},
		},
		Spec: v1.PodSpec{SchedulerName: yunikorn},
	}
	pod2 := &v1.Pod{
		TypeMeta: apis.TypeMeta{
			Kind:       kindPod,
			APIVersion: "v1",
		},
		ObjectMeta: apis.ObjectMeta{
			Name: appID2,
			UID:  uid2,
			Annotations: map[string]string{
				constants.AnnotationApplicationID: appID2,
			},
		},
		Spec: v1.PodSpec{SchedulerName: yunikorn},
	}

	context.AddPod(pod1)
	context.AddPod(pod2)
	pod := context.schedulerCache.GetPod(uid1)
	assert.Assert(t, pod != nil, "pod1 is not present after adding")
	pod = context.schedulerCache.GetPod(uid2)
	assert.Assert(t, pod != nil, "pod2 is not present after adding")

	// these should not fail, but here for completeness
	context.DeletePod(nil)
	context.DeletePod(cache.DeletedFinalStateUnknown{Key: uid0, Obj: nil})

	context.DeletePod(pod1)
	pod = context.schedulerCache.GetPod(uid1)
	assert.Check(t, pod == nil, "pod1 is still present")

	context.DeletePod(cache.DeletedFinalStateUnknown{Key: uid2, Obj: pod2})
	pod = context.schedulerCache.GetPod(uid2)
	assert.Check(t, pod == nil, "pod2 is still present")
}

func TestUpdateForeignPod(t *testing.T) {
	context, apiProvider := initContextAndAPIProviderForTest()
	dispatcher.Start()
	defer dispatcher.UnregisterAllEventHandlers()
	defer dispatcher.Stop()

	var allocRequest *si.AllocationRequest
	apiProvider.MockSchedulerAPIUpdateAllocationFn(func(request *si.AllocationRequest) error {
		allocRequest = request
		return nil
	})
	apiProvider.MockSchedulerAPIUpdateNodeFn(func(request *si.NodeRequest) error {
		for _, node := range request.Nodes {
			if node.Action == si.NodeInfo_CREATE_DRAIN {
				dispatcher.Dispatch(CachedSchedulerNodeEvent{
					NodeID: node.NodeID,
					Event:  NodeAccepted,
				})
			}
		}
		return nil
	})

	host1 := nodeForTest(Host1, "10G", "10") // add existing foreign pod
	context.updateNode(nil, host1)

	// pod is not assigned to any node
	pod1 := foreignPod(podName1, "1G", "500m")
	pod1.Status.Phase = v1.PodPending
	// pod is assigned to a node
	pod2 := foreignPod(podName2, "1G", "500m")
	pod2.Spec.NodeName = Host1
	pod2.Status.Phase = v1.PodPending

	pod3 := pod2.DeepCopy()
	pod3.Spec.NodeName = ""
	pod3.Status.Phase = v1.PodPending
	pod4 := pod2.DeepCopy()
	request := make(map[v1.ResourceName]resource.Quantity)
	request[v1.ResourceMemory] = resource.MustParse("2G")
	request[v1.ResourceCPU] = resource.MustParse("1")
	pod4.Spec.Containers[0].Resources.Requests = request
	pod5 := pod2.DeepCopy()
	pod5.Status.Phase = v1.PodFailed

	tests := []struct {
		name     string
		oldPod   *v1.Pod
		newPod   *v1.Pod
		allocate bool
		cached   bool
		release  bool
	}{
		{"add not assigned", nil, pod1, false, false, false},
		{"add assign", nil, pod2, true, true, false},
		{"add terminated", nil, pod5, false, false, false},
		{"update no change", pod1, pod1.DeepCopy(), false, false, false},
		{"update assigned no change", pod2, pod2.DeepCopy(), false, true, false},
		{"update to assign", pod3, pod2, true, true, false},
		{"update assigned change", pod2, pod4, true, true, false},
		{"update terminated", pod2, pod5, true, false, true},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if tc.oldPod == nil {
				context.schedulerCache.RemovePod(tc.newPod) // this might log spew...
			} else if tc.oldPod.Spec.NodeName != "" {
				context.schedulerCache.UpdatePod(tc.oldPod)
			}
			allocRequest = nil
			context.UpdatePod(tc.oldPod, tc.newPod)
			assert.Equal(t, allocRequest != nil, tc.allocate, "unexpected allocation returned")
			pod := context.schedulerCache.GetPod(string(tc.newPod.UID))
			assert.Equal(t, pod != nil, tc.cached, "pod cache shows incorrect pod")
			if tc.allocate {
				assertForeignPodAllocation(t, tc.newPod.Name, Host1, allocRequest, tc.release)
			}
			if tc.cached {
				context.schedulerCache.RemovePod(tc.newPod) // this might log spew...
			}
		})
	}
}

func assertForeignPodAllocation(t *testing.T, podName, host string, allocRequest *si.AllocationRequest, release bool) {
	t.Helper()
	assert.Assert(t, allocRequest != nil, "expected allocation request")
	if release {
		assert.Assert(t, allocRequest.Releases != nil)
		assert.Equal(t, 1, len(allocRequest.Releases.AllocationsToRelease))
		assert.Equal(t, podName, allocRequest.Releases.AllocationsToRelease[0].AllocationKey)
		assert.Equal(t, constants.DefaultPartition, allocRequest.Releases.AllocationsToRelease[0].PartitionName)
		assert.Equal(t, "", allocRequest.Releases.AllocationsToRelease[0].ApplicationID)
		assert.Equal(t, si.TerminationType_STOPPED_BY_RM, allocRequest.Releases.AllocationsToRelease[0].TerminationType)
	} else {
		assert.Equal(t, 1, len(allocRequest.Allocations))
		tags := allocRequest.Allocations[0].AllocationTags
		assert.Equal(t, 4, len(tags))
		assert.Equal(t, siCommon.AllocTypeDefault, tags[siCommon.Foreign])
		assert.Equal(t, tags["kubernetes.io/meta/namespace"], "testNamespace")
		assert.Equal(t, tags["kubernetes.io/meta/podName"], podName)
		assert.Equal(t, podName, allocRequest.Allocations[0].AllocationKey)
		assert.Equal(t, host, allocRequest.Allocations[0].NodeID)
		policy := allocRequest.Allocations[0].PreemptionPolicy
		assert.Assert(t, policy != nil, "foreign allocation must carry a preemption policy")
		assert.Assert(t, policy.AllowPreemptSelf, "plain foreign pod should be preemptable by default")
		assert.Assert(t, !policy.AllowPreemptOther, "foreign pod must not preempt others")
	}
}

func TestIsPodPreemptSelfAllowed(t *testing.T) {
	context, _ := initContextAndAPIProviderForTest()
	context.addPriorityClass(&schedulingv1.PriorityClass{
		ObjectMeta: apis.ObjectMeta{
			Name:        "no-preempt",
			Annotations: map[string]string{constants.AnnotationAllowPreemption: constants.False},
		},
		Value: 100,
	})
	tests := []struct {
		name          string
		namespace     string
		labels        map[string]string
		annotation    string
		priorityClass string
		expected      bool
	}{
		{"no annotation, no priority class", "", nil, "", "", true},
		{"no annotation, unknown priority class", "", nil, "", "unknown", true},
		{"no annotation, priority class opted out", "", nil, "", "no-preempt", false},
		{"annotation true overrides priority class", "", nil, constants.True, "no-preempt", true},
		{"annotation false", "", nil, constants.False, "", false},
		{"yunikorn pod in scheduler namespace", context.namespace, map[string]string{constants.LabelApp: constants.YunikornPod}, "", "", false},
		{"yunikorn pod ignores allow-preemption true", context.namespace, map[string]string{constants.LabelApp: constants.YunikornPod}, constants.True, "", false},
		{"non-yunikorn pod in scheduler namespace", context.namespace, map[string]string{constants.LabelApp: "workload"}, "", "", true},
		{"yunikorn app label in other namespace", "other-ns", map[string]string{constants.LabelApp: constants.YunikornPod}, "", "", true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			pod := &v1.Pod{
				ObjectMeta: apis.ObjectMeta{
					Namespace: tt.namespace,
					Labels:    tt.labels,
				},
				Spec: v1.PodSpec{PriorityClassName: tt.priorityClass},
			}
			if tt.annotation != "" {
				pod.Annotations = map[string]string{constants.AnnotationAllowPreemption: tt.annotation}
			}
			assert.Equal(t, tt.expected, context.IsPodPreemptSelfAllowed(pod))
		})
	}
	assert.Equal(t, true, context.IsPodPreemptSelfAllowed(nil))
}

func TestUpdateForeignPodPreemptionPolicyFromAnnotation(t *testing.T) {
	context, apiProvider := initContextAndAPIProviderForTest()
	var allocRequest *si.AllocationRequest
	apiProvider.MockSchedulerAPIUpdateAllocationFn(func(request *si.AllocationRequest) error {
		allocRequest = request
		return nil
	})
	context.schedulerCache.UpdateNode(nodeForTest(Host1, "10G", "10"))
	pod := foreignPod(podName1, "1G", "500m")
	pod.Status.Phase = v1.PodRunning
	pod.Spec.NodeName = Host1
	pod.Annotations = map[string]string{constants.AnnotationAllowPreemption: constants.False}
	context.AddPod(pod)
	assert.Assert(t, allocRequest != nil, "expected allocation request")
	assert.Equal(t, 1, len(allocRequest.Allocations))
	policy := allocRequest.Allocations[0].PreemptionPolicy
	assert.Assert(t, policy != nil, "foreign allocation must carry a preemption policy")
	assert.Assert(t, !policy.AllowPreemptSelf, "opted-out foreign pod must not be preemptable")
	assert.Equal(t, siCommon.AllocTypeDefault, allocRequest.Allocations[0].AllocationTags[siCommon.Foreign])

	// YuniKorn control-plane pod must still be tracked as a foreign allocation, but marked non-preemptable
	allocRequest = nil
	ykPod := foreignPod("yunikorn-scheduler", "1G", "500m")
	ykPod.Namespace = context.namespace
	ykPod.Labels = map[string]string{constants.LabelApp: constants.YunikornPod}
	ykPod.Status.Phase = v1.PodRunning
	ykPod.Spec.NodeName = Host1
	context.AddPod(ykPod)
	assert.Assert(t, allocRequest != nil, "expected allocation request for YuniKorn control-plane pod")
	assert.Equal(t, 1, len(allocRequest.Allocations))
	assert.Equal(t, siCommon.AllocTypeNonPreemptable, allocRequest.Allocations[0].AllocationTags[siCommon.Foreign])
	ykPolicy := allocRequest.Allocations[0].PreemptionPolicy
	assert.Assert(t, ykPolicy != nil, "YuniKorn foreign allocation must carry a preemption policy")
	assert.Assert(t, !ykPolicy.AllowPreemptSelf, "YuniKorn control-plane pod must not be preemptable")
}

func TestDeleteForeignPod(t *testing.T) {
	context, apiProvider := initContextAndAPIProviderForTest()

	var allocRequest *si.AllocationRequest
	apiProvider.MockSchedulerAPIUpdateAllocationFn(func(request *si.AllocationRequest) error {
		allocRequest = request
		return nil
	})

	// add existing foreign pod
	pod1 := foreignPod(podName1, "1G", "500m")
	pod1.Status.Phase = v1.PodRunning
	pod1.Spec.NodeName = Host1
	context.AddPod(pod1)
	allocRequest = nil
	context.DeletePod(pod1)

	assert.Assert(t, allocRequest != nil, "update not executed")
	assert.Equal(t, 0, len(allocRequest.Allocations))
	assert.Assert(t, allocRequest.Releases != nil)
	assert.Equal(t, 1, len(allocRequest.Releases.AllocationsToRelease))
	assert.Equal(t, podName1, allocRequest.Releases.AllocationsToRelease[0].AllocationKey)
	assert.Equal(t, constants.DefaultPartition, allocRequest.Releases.AllocationsToRelease[0].PartitionName)
	assert.Equal(t, "", allocRequest.Releases.AllocationsToRelease[0].ApplicationID)
	assert.Equal(t, si.TerminationType_STOPPED_BY_RM, allocRequest.Releases.AllocationsToRelease[0].TerminationType)
	pod := context.schedulerCache.GetPod(string(pod1.UID))
	assert.Assert(t, pod == nil, "deleted pod found in cache")
}

func TestPreemptForeignPod(t *testing.T) {
	context, apiProvider := initContextAndAPIProviderForTest()
	context.schedulerCache.UpdateNode(nodeForTest(Host1, "10G", "10"))
	recorder := k8sEvents.NewFakeRecorder(1024)
	events.SetRecorder(recorder)
	defer events.SetRecorder(events.NewMockedRecorder())

	var allocRequests []*si.AllocationRequest
	apiProvider.MockSchedulerAPIUpdateAllocationFn(func(request *si.AllocationRequest) error {
		allocRequests = append(allocRequests, request)
		return nil
	})

	var deletedPod atomic.Pointer[v1.Pod]
	apiProvider.MockDeleteFn(func(pod *v1.Pod) error {
		deletedPod.Store(pod)
		return nil
	})

	pod1 := foreignPod(podForeignName, "1G", "500m")
	pod1.UID = podForeignUID
	pod1.Status.Phase = v1.PodRunning
	pod1.Spec.NodeName = Host1
	context.AddPod(pod1)
	allocRequests = nil

	context.PreemptForeignPod(t.Context(), podForeignUID, "preempting for ask-1")

	err := utils.WaitForCondition(func() bool {
		return deletedPod.Load() != nil
	}, 10*time.Millisecond, time.Second)
	assert.NilError(t, err, "expected KubeClient.Delete to be invoked for foreign pod")
	assert.Equal(t, podForeignName, deletedPod.Load().Name)
	assert.Equal(t, types.UID(podForeignUID), deletedPod.Load().UID)

	err = utils.WaitForCondition(func() bool {
		return len(recorder.Events) == 1
	}, 10*time.Millisecond, time.Second)
	assert.NilError(t, err, "expected Preempted event to be emitted")
	ev := <-recorder.Events
	assert.Assert(t, strings.Contains(ev, "Preempted"), "expected Preempted reason in event, got: %s", ev)
	assert.Assert(t, strings.Contains(ev, "preempting for ask-1"), "expected message in event, got: %s", ev)

	// Pod must stay in schedulerCache until K8s confirms termination/deletion
	assert.Assert(t, context.schedulerCache.GetPod(podForeignUID) != nil, "foreign pod must remain in schedulerCache until informer confirms termination")
	assert.Equal(t, 0, len(allocRequests), "release must not be sent before K8s confirms pod termination")

	// Simulate K8s informer reporting pod termination -> triggers cache removal & core release
	pod1Terminated := pod1.DeepCopy()
	pod1Terminated.Status.Phase = v1.PodFailed
	context.UpdatePod(pod1, pod1Terminated)

	assert.Assert(t, context.schedulerCache.GetPod(podForeignUID) == nil, "terminated foreign pod should be removed from schedulerCache")
	assert.Equal(t, 1, len(allocRequests), "expected release request to core after pod terminated")
	assert.Assert(t, allocRequests[0].Releases != nil)
	assert.Equal(t, podForeignUID, allocRequests[0].Releases.AllocationsToRelease[0].AllocationKey)
	assert.Equal(t, "", allocRequests[0].Releases.AllocationsToRelease[0].ApplicationID)
}

func TestPreemptForeignPod_RetryAndTerminalErrors(t *testing.T) {
	testBackoff := wait.Backoff{
		Steps:    4,
		Duration: 5 * time.Millisecond,
		Factor:   1.5,
		Cap:      50 * time.Millisecond,
	}

	t.Run("retries transient error until success", func(t *testing.T) {
		context, apiProvider := initContextAndAPIProviderForTest()
		context.foreignPodDeleteBackoff = testBackoff
		pod := foreignPod(podForeignName, "1G", "500m")
		pod.UID = podForeignUID
		pod.Status.Phase = v1.PodRunning
		pod.Spec.NodeName = Host1
		context.AddPod(pod)

		var attempts atomic.Int32
		apiProvider.MockDeleteFn(func(_ *v1.Pod) error {
			if attempts.Add(1) < 3 {
				return errors.New("temporary apiserver error")
			}
			return nil
		})

		context.PreemptForeignPod(t.Context(), podForeignUID, "")
		err := utils.WaitForCondition(func() bool {
			return attempts.Load() == 3
		}, 5*time.Millisecond, time.Second)
		assert.NilError(t, err, "expected transient Delete error to be retried until attempt 3")
	})

	t.Run("does not retry on NotFound or Conflict", func(t *testing.T) {
		for _, termErr := range []error{
			apierrors.NewNotFound(schema.GroupResource{Resource: "pods"}, podForeignName),
			apierrors.NewConflict(schema.GroupResource{Resource: "pods"}, podForeignName, nil),
		} {
			context, apiProvider := initContextAndAPIProviderForTest()
			context.foreignPodDeleteBackoff = testBackoff
			pod := foreignPod(podForeignName, "1G", "500m")
			pod.UID = podForeignUID
			pod.Status.Phase = v1.PodRunning
			pod.Spec.NodeName = Host1
			context.AddPod(pod)

			var attempts atomic.Int32
			done := make(chan struct{})
			apiProvider.MockDeleteFn(func(_ *v1.Pod) error {
				attempts.Add(1)
				close(done)
				return termErr
			})

			context.PreemptForeignPod(t.Context(), podForeignUID, "")
			select {
			case <-done:
			case <-time.After(time.Second):
				t.Fatal("Delete was not invoked")
			}
			time.Sleep(30 * time.Millisecond)
			assert.Equal(t, int32(1), attempts.Load(), "terminal error %v must not be retried", termErr)
		}
	})

	t.Run("missing pod in cache is a safe no-op", func(t *testing.T) {
		context, apiProvider := initContextAndAPIProviderForTest()
		context.foreignPodDeleteBackoff = testBackoff
		var attempts atomic.Int32
		apiProvider.MockDeleteFn(func(_ *v1.Pod) error {
			attempts.Add(1)
			return nil
		})
		context.PreemptForeignPod(t.Context(), "non-existent-uid", "")
		time.Sleep(20 * time.Millisecond)
		assert.Equal(t, int32(0), attempts.Load())
	})

	t.Run("aborts retries when stopCtx is canceled", func(t *testing.T) {
		context, apiProvider := initContextAndAPIProviderForTest()
		context.foreignPodDeleteBackoff = testBackoff
		pod := foreignPod(podForeignName, "1G", "500m")
		pod.UID = podForeignUID
		pod.Status.Phase = v1.PodRunning
		pod.Spec.NodeName = Host1
		context.AddPod(pod)

		stopCtx, cancel := stdctx.WithCancel(t.Context())
		cancel()

		var attempts atomic.Int32
		apiProvider.MockDeleteFn(func(_ *v1.Pod) error {
			attempts.Add(1)
			return errors.New("should not run when canceled")
		})
		context.PreemptForeignPod(stopCtx, podForeignUID, "")
		time.Sleep(30 * time.Millisecond)
		assert.Equal(t, int32(0), attempts.Load())
	})
}

func TestPreemptForeignPod_RefusesYuniKornPod(t *testing.T) {
	context, apiProvider := initContextAndAPIProviderForTest()
	recorder := k8sEvents.NewFakeRecorder(16)
	events.SetRecorder(recorder)
	defer events.SetRecorder(events.NewMockedRecorder())

	ykPod := foreignPod("yunikorn-scheduler", "1G", "500m")
	ykPod.UID = podForeignUID
	ykPod.Namespace = context.namespace
	ykPod.Labels = map[string]string{constants.LabelApp: constants.YunikornPod}
	ykPod.Status.Phase = v1.PodRunning
	ykPod.Spec.NodeName = Host1
	context.AddPod(ykPod)

	var attempts atomic.Int32
	apiProvider.MockDeleteFn(func(_ *v1.Pod) error {
		attempts.Add(1)
		return nil
	})

	context.PreemptForeignPod(t.Context(), podForeignUID, "should not preempt self")
	time.Sleep(20 * time.Millisecond)
	assert.Equal(t, int32(0), attempts.Load(), "YuniKorn control-plane pod must not be deleted")
	assert.Equal(t, 0, len(recorder.Events), "Preempted event must not be emitted for YuniKorn pod")
	assert.Assert(t, context.schedulerCache.GetPod(podForeignUID) != nil)
}

func TestUpdateForeignPod_TerminatingSkipsResourceUpdate(t *testing.T) {
	context, apiProvider := initContextAndAPIProviderForTest()
	context.schedulerCache.UpdateNode(nodeForTest(Host1, "10G", "10"))

	var allocRequests []*si.AllocationRequest
	apiProvider.MockSchedulerAPIUpdateAllocationFn(func(request *si.AllocationRequest) error {
		allocRequests = append(allocRequests, request)
		return nil
	})

	pod1 := foreignPod(podForeignName, "1G", "500m")
	pod1.UID = podForeignUID
	pod1.Status.Phase = v1.PodRunning
	pod1.Spec.NodeName = Host1
	context.AddPod(pod1)
	assert.Equal(t, 1, len(allocRequests))
	allocRequests = nil

	// Pod gets DeletionTimestamp and an in-place resource change while still Running:
	// must NOT send a new Allocation update to core that could overwrite preempted state.
	now := apis.Now()
	pod1Terminating := foreignPod(podForeignName, "2G", "1000m")
	pod1Terminating.UID = podForeignUID
	pod1Terminating.Status.Phase = v1.PodRunning
	pod1Terminating.Spec.NodeName = Host1
	pod1Terminating.DeletionTimestamp = &now
	context.UpdatePod(pod1, pod1Terminating)
	assert.Equal(t, 0, len(allocRequests), "terminating foreign pod must not send resource update to core")
	assert.Assert(t, context.schedulerCache.GetPod(podForeignUID) != nil, "terminating foreign pod should remain in cache")
}

func TestAddTaskRejectsLatePlaceholder(t *testing.T) {
	context, _ := initContextAndAPIProviderForTest()

	context.AddApplication(&AddApplicationRequest{
		Metadata: ApplicationMetadata{
			ApplicationID: appID1,
			QueueName:     queueNameA,
			User:          testUser,
		},
	})
	app := context.applications[appID1]
	// the application has already left gang reservation
	app.SetState(ApplicationStates().Running)

	phPod := &v1.Pod{
		ObjectMeta: apis.ObjectMeta{
			Name:      "late-placeholder",
			Namespace: "default",
			UID:       "placeholder-uid",
		},
	}
	task := context.AddTask(&AddTaskRequest{
		Metadata: TaskMetadata{
			ApplicationID: appID1,
			TaskID:        "placeholder-uid",
			Pod:           phPod,
			Placeholder:   true,
		},
	})
	// the placeholder task must not be tracked once the app left reservation
	assert.Assert(t, task == nil)
	assert.Assert(t, app.GetTask("placeholder-uid") == nil)
	assert.Equal(t, len(app.GetNewTasks()), 0)
}

func TestAddTaskAllowsPlaceholderWhileReserving(t *testing.T) {
	context, _ := initContextAndAPIProviderForTest()

	context.AddApplication(&AddApplicationRequest{
		Metadata: ApplicationMetadata{
			ApplicationID: appID1,
			QueueName:     queueNameA,
			User:          testUser,
		},
	})
	app := context.applications[appID1]
	app.SetState(ApplicationStates().Reserving)

	phPod := &v1.Pod{
		ObjectMeta: apis.ObjectMeta{
			Name:      "reserving-placeholder",
			Namespace: "default",
			UID:       "placeholder-uid",
		},
	}
	task := context.AddTask(&AddTaskRequest{
		Metadata: TaskMetadata{
			ApplicationID: appID1,
			TaskID:        "placeholder-uid",
			Pod:           phPod,
			Placeholder:   true,
		},
	})
	// placeholders are expected to be tracked while the app is reserving
	assert.Assert(t, task != nil)
	assert.Assert(t, app.GetTask("placeholder-uid") != nil)
}

func TestAddTask(t *testing.T) {
	context := initContextForTest()

	// add a new application
	context.AddApplication(&AddApplicationRequest{
		Metadata: ApplicationMetadata{
			ApplicationID: appID1,
			QueueName:     queueNameA,
			User:          testUser,
			Tags:          nil,
		},
	})
	assert.Equal(t, len(context.applications), 1)
	assert.Assert(t, context.applications[appID1] != nil)
	assert.Equal(t, context.applications[appID1].GetApplicationState(), ApplicationStates().New)
	assert.Equal(t, len(context.applications[appID1].GetPendingTasks()), 0)

	// add a tasks to the existing application
	task := context.AddTask(&AddTaskRequest{
		Metadata: TaskMetadata{
			ApplicationID: appID1,
			TaskID:        taskUID1,
			Pod:           &v1.Pod{},
		},
	})
	assert.Assert(t, task != nil)
	assert.Equal(t, task.GetTaskID(), taskUID1)

	// add another task
	task = context.AddTask(&AddTaskRequest{
		Metadata: TaskMetadata{
			ApplicationID: appID1,
			TaskID:        taskUID2,
			Pod:           &v1.Pod{},
		},
	})
	assert.Assert(t, task != nil)
	assert.Equal(t, task.GetTaskID(), taskUID2)

	// add a task with dup taskID
	task = context.AddTask(&AddTaskRequest{
		Metadata: TaskMetadata{
			ApplicationID: appID1,
			TaskID:        taskUID2,
			Pod:           &v1.Pod{},
		},
	})
	assert.Assert(t, task != nil)
	assert.Equal(t, task.GetTaskID(), taskUID2)

	// add a task without app's appearance
	task = context.AddTask(&AddTaskRequest{
		Metadata: TaskMetadata{
			ApplicationID: non_existing_appID,
			TaskID:        taskUID1,
			Pod:           &v1.Pod{},
		},
	})
	assert.Assert(t, task == nil)

	// verify number of tasks in cache
	assert.Equal(t, len(context.applications[appID1].GetNewTasks()), 2)
}

//nolint:funlen
func TestRecoverTask(t *testing.T) {
	context, apiProvider := initContextAndAPIProviderForTest()
	dispatcher.Start()
	dispatcher.RegisterEventHandler("TestAppHandler", dispatcher.EventTypeApp, context.ApplicationEventHandler())
	dispatcher.RegisterEventHandler("TestTaskHandler", dispatcher.EventTypeTask, context.TaskEventHandler())
	defer dispatcher.UnregisterAllEventHandlers()
	defer dispatcher.Stop()

	apiProvider.MockSchedulerAPIUpdateAllocationFn(func(request *si.AllocationRequest) error {
		for _, alloc := range request.Allocations {
			if alloc.NodeID != "" {
				dispatcher.Dispatch(AllocatedTaskEvent{
					applicationID: alloc.ApplicationID,
					taskID:        alloc.AllocationKey,
					nodeID:        alloc.NodeID,
					allocationKey: alloc.AllocationKey,
					event:         TaskAllocated,
				})
			}
		}
		return nil
	})

	// add a new application
	app := context.AddApplication(&AddApplicationRequest{
		Metadata: ApplicationMetadata{
			ApplicationID: appID,
			QueueName:     queue,
			User:          testUser,
			Tags:          nil,
		},
	})
	assert.Equal(t, len(context.applications), 1)
	assert.Assert(t, context.applications[appID] != nil)
	assert.Equal(t, len(context.applications[appID].GetPendingTasks()), 0)

	// add a tasks to the existing application
	// this task was already allocated and Running
	task := context.AddTask(&AddTaskRequest{
		Metadata: TaskMetadata{
			ApplicationID: appID,
			TaskID:        taskUID1,
			Pod:           newPodHelper(podName1, podNamespace, taskUID1, fakeNodeName, appID, v1.PodRunning),
		},
	})
	assert.Assert(t, task != nil)
	assert.Equal(t, task.GetTaskID(), taskUID1)

	app.SetState("Running")
	app.Schedule()

	// wait for task to transition to bound state
	err := utils.WaitForCondition(func() bool {
		return task.GetTaskState() == TaskStates().Bound
	}, 100*time.Millisecond, 3*time.Second)
	assert.NilError(t, err, "failed to wait for allocation allocationKey being set for task")

	// add a tasks to the existing application
	// this task was already completed with state: Succeed
	task = context.AddTask(&AddTaskRequest{
		Metadata: TaskMetadata{
			ApplicationID: appID,
			TaskID:        taskUID2,
			Pod:           newPodHelper(podName2, podNamespace, taskUID2, fakeNodeName, appID, v1.PodSucceeded),
		},
	})
	assert.Assert(t, task != nil)
	assert.Equal(t, task.GetTaskID(), taskUID2)
	assert.Equal(t, task.GetTaskState(), TaskStates().Completed)

	// add a tasks to the existing application
	// this task was already completed with state: Succeed
	task = context.AddTask(&AddTaskRequest{
		Metadata: TaskMetadata{
			ApplicationID: appID,
			TaskID:        taskUID3,
			Pod:           newPodHelper(podName3, podNamespace, taskUID3, fakeNodeName, appID, v1.PodFailed),
		},
	})
	assert.Assert(t, task != nil)
	assert.Equal(t, task.GetTaskID(), taskUID3)
	assert.Equal(t, task.GetTaskState(), TaskStates().Completed)

	// add a tasks to the existing application
	// this task pod is still Pending
	task = context.AddTask(&AddTaskRequest{
		Metadata: TaskMetadata{
			ApplicationID: appID,
			TaskID:        taskUID4,
			Pod:           newPodHelper(podName4, podNamespace, taskUID4, "", appID, v1.PodPending),
		},
	})
	assert.Assert(t, task != nil)
	assert.Equal(t, task.GetTaskID(), taskUID4)
	assert.Equal(t, task.GetTaskState(), TaskStates().New)

	// make sure the recovered task is added to the app
	app, exist := context.applications[appID]
	assert.Equal(t, exist, true)
	assert.Equal(t, len(app.getTasks(TaskStates().Bound)), 1)
	assert.Equal(t, len(app.getTasks(TaskStates().Completed)), 2)
	assert.Equal(t, len(app.getTasks(TaskStates().New)), 1)

	taskInfoVerifiers := []struct {
		taskID                string
		expectedState         string
		expectedAllocationKey string
		expectedPodName       string
		expectedNodeName      string
	}{
		{taskUID1, TaskStates().Bound, taskUID1, podName1, fakeNodeName},
		{taskUID2, TaskStates().Completed, taskUID2, podName2, fakeNodeName},
		{taskUID3, TaskStates().Completed, taskUID3, podName3, fakeNodeName},
		{taskUID4, TaskStates().New, "", podName4, ""},
	}

	for _, tt := range taskInfoVerifiers {
		t.Run(tt.taskID, func(t *testing.T) {
			// verify the info for the recovered task
			rt := app.GetTask(tt.taskID)
			assert.Equal(t, rt.GetTaskState(), tt.expectedState)
			assert.Equal(t, rt.allocationKey, tt.expectedAllocationKey)
			assert.Equal(t, rt.pod.Name, tt.expectedPodName)
			assert.Equal(t, rt.alias, fmt.Sprintf("%s/%s", podNamespace, tt.expectedPodName))
			assert.Equal(t, rt.GetNodeName(), tt.expectedNodeName)
		})
	}
}

func TestTaskReleaseAfterRecovery(t *testing.T) {
	context, apiProvider := initContextAndAPIProviderForTest()
	dispatcher.RegisterEventHandler("TestAppHandler", dispatcher.EventTypeApp, context.ApplicationEventHandler())
	dispatcher.RegisterEventHandler("TestTaskHandler", dispatcher.EventTypeTask, context.TaskEventHandler())
	dispatcher.Start()
	defer dispatcher.UnregisterAllEventHandlers()
	defer dispatcher.Stop()

	apiProvider.MockSchedulerAPIUpdateAllocationFn(func(request *si.AllocationRequest) error {
		for _, alloc := range request.Allocations {
			if alloc.NodeID != "" {
				dispatcher.Dispatch(AllocatedTaskEvent{
					applicationID: alloc.ApplicationID,
					taskID:        alloc.AllocationKey,
					nodeID:        alloc.NodeID,
					allocationKey: alloc.AllocationKey,
					event:         TaskAllocated,
				})
			}
		}
		return nil
	})

	// do app recovery, first recover app, then tasks
	// add application to recovery
	app := context.AddApplication(&AddApplicationRequest{
		Metadata: ApplicationMetadata{
			ApplicationID: appID,
			QueueName:     queueNameA,
			User:          testUser,
			Tags:          nil,
		},
	})
	assert.Equal(t, len(context.applications), 1)
	assert.Assert(t, context.applications[appID] != nil)
	assert.Equal(t, len(context.applications[appID].GetPendingTasks()), 0)

	// add a tasks to the existing application
	task0 := context.AddTask(&AddTaskRequest{
		Metadata: TaskMetadata{
			ApplicationID: appID,
			TaskID:        taskUID1,
			Pod:           newPodHelper(podName1, podNamespace, pod1UID, fakeNodeName, appID, v1.PodRunning),
		},
	})

	assert.Assert(t, task0 != nil)
	assert.Equal(t, task0.GetTaskID(), taskUID1)

	app.SetState("Running")
	app.Schedule()

	// wait for task to transition to bound state
	err := utils.WaitForCondition(func() bool {
		return task0.GetTaskState() == TaskStates().Bound
	}, 100*time.Millisecond, 3*time.Second)
	assert.NilError(t, err, "failed to wait for allocation allocationKey being set for task0")

	task1 := context.AddTask(&AddTaskRequest{
		Metadata: TaskMetadata{
			ApplicationID: appID,
			TaskID:        taskUID2,
			Pod:           newPodHelper(podName2, podNamespace, pod2UID, fakeNodeName, appID, v1.PodRunning),
		},
	})

	assert.Assert(t, task1 != nil)
	assert.Equal(t, task1.GetTaskID(), pod2UID)

	app.Schedule()

	// wait for task to transition to bound state
	err = utils.WaitForCondition(func() bool {
		return task1.GetTaskState() == TaskStates().Bound
	}, 100*time.Millisecond, 3*time.Second)
	assert.NilError(t, err, "failed to wait for allocation allocationKey being set for task1")

	// app should have 2 tasks recovered
	app, exist := context.applications[appID]
	assert.Equal(t, exist, true)
	assert.Equal(t, len(app.GetBoundTasks()), 2)

	// release one of the tasks
	context.notifyTaskComplete(app, pod2UID)

	// wait for release
	err = utils.WaitForCondition(func() bool {
		return task1.GetTaskState() == TaskStates().Completed
	}, 100*time.Millisecond, 3*time.Second)
	assert.NilError(t, err, "release should be completed for task1")

	// expect to see:
	//  - task0 is still there
	//  - task1 gets released
	assert.Equal(t, task0.GetTaskState(), TaskStates().Bound)
	assert.Equal(t, task1.GetTaskState(), TaskStates().Completed)
}

func TestRemoveTask(t *testing.T) {
	context := initContextForTest()

	// add a new application
	context.AddApplication(&AddApplicationRequest{
		Metadata: ApplicationMetadata{
			ApplicationID: appID1,
			QueueName:     queueNameA,
			User:          testUser,
			Tags:          nil,
		},
	})

	// add 2 tasks
	context.AddTask(&AddTaskRequest{
		Metadata: TaskMetadata{
			ApplicationID: appID1,
			TaskID:        taskUID1,
			Pod:           &v1.Pod{},
		},
	})
	context.AddTask(&AddTaskRequest{
		Metadata: TaskMetadata{
			ApplicationID: appID1,
			TaskID:        taskUID2,
			Pod:           &v1.Pod{},
		},
	})

	// verify app and tasks
	app := context.GetApplication(appID1)
	assert.Assert(t, app != nil)

	// now app should have 2 tasks
	assert.Equal(t, len(app.GetNewTasks()), 2)

	// try to remove a non-exist task
	context.RemoveTask(appID1, taskUnknown)
	assert.Equal(t, len(app.GetNewTasks()), 2)

	// try to remove a task from non-exist application
	context.RemoveTask(non_existing_appID, taskUID1)
	assert.Equal(t, len(app.GetNewTasks()), 2)

	// this should success
	context.RemoveTask(appID1, taskUID1)

	// now only 1 task left
	assert.Equal(t, len(app.GetNewTasks()), 1)

	// this should success
	context.RemoveTask(appID1, taskUID2)

	// now there is no task left
	assert.Equal(t, len(app.GetNewTasks()), 0)
}

func TestGetTask(t *testing.T) {
	// add 3 applications
	context := initContextForTest()
	app1 := NewApplication(appID1, queueNameA, testUser, testGroups, map[string]string{}, newMockSchedulerAPI())
	app2 := NewApplication(appID2, queueNameB, testUser, testGroups, map[string]string{}, newMockSchedulerAPI())
	app3 := NewApplication(appID3, queueNameC, testUser, testGroups, map[string]string{}, newMockSchedulerAPI())
	context.applications[appID1] = app1
	context.applications[appID2] = app2
	context.applications[appID3] = app3
	pod1 := &v1.Pod{
		TypeMeta: apis.TypeMeta{
			Kind:       kindPod,
			APIVersion: "v1",
		},
		ObjectMeta: apis.ObjectMeta{
			Name: taskUID1,
			UID:  uid1,
		},
	}
	pod2 := &v1.Pod{
		TypeMeta: apis.TypeMeta{
			Kind:       kindPod,
			APIVersion: "v1",
		},
		ObjectMeta: apis.ObjectMeta{
			Name: taskUID2,
			UID:  uid2,
		},
	}
	// New task to application 1
	// set task state in Pending (non-terminated)
	task1 := NewTask(taskUID1, app1, context, pod1)
	app1.taskMap[taskUID1] = task1
	task1.sm.SetState(TaskStates().Pending)
	// New task to application 2
	// set task state in Failed (terminated)
	task2 := NewTask(taskUID2, app2, context, pod2)
	app2.taskMap[taskUID2] = task2
	task2.sm.SetState(TaskStates().Failed)

	task := context.getTask(appID1, taskUID1)
	assert.Assert(t, task == task1)

	task = context.getTask(non_existing_appID, taskUID1)
	assert.Assert(t, task == nil)

	task = context.getTask(appID1, taskUnknown)
	assert.Assert(t, task == nil)

	task = context.getTask(appID3, taskUID3)
	assert.Assert(t, task == nil)
}

func TestNodeEventFailsPublishingWithoutNode(t *testing.T) {
	recorder := k8sEvents.NewFakeRecorder(1024)
	events.SetRecorder(recorder)
	defer events.SetRecorder(events.NewMockedRecorder())
	context := initContextForTest()

	eventRecords := make([]*si.EventRecord, 0)
	message := "non_existing_node_related_message"
	eventRecords = append(eventRecords, &si.EventRecord{
		Type:     si.EventRecord_NODE,
		ObjectID: "non_existing_host",
		Message:  message,
	})
	context.PublishEvents(eventRecords)

	// check that the event has been published
	select {
	case event := <-recorder.Events:
		log.Log(log.Test).Info(event)
		if strings.Contains(event, message) {
			t.Fatal("event should not be published if the pod does not exist")
		}
	default:
		break
	}
}

func TestNodeEventPublishedCorrectly(t *testing.T) {
	recorder := k8sEvents.NewFakeRecorder(1024)
	events.SetRecorder(recorder)
	defer events.SetRecorder(events.NewMockedRecorder())

	context, apiProvider := initContextAndAPIProviderForTest()
	dispatcher.Start()
	defer dispatcher.UnregisterAllEventHandlers()
	defer dispatcher.Stop()

	apiProvider.MockSchedulerAPIUpdateNodeFn(func(request *si.NodeRequest) error {
		for _, node := range request.Nodes {
			dispatcher.Dispatch(CachedSchedulerNodeEvent{
				NodeID: node.NodeID,
				Event:  NodeAccepted,
			})
		}
		return nil
	})

	node := v1.Node{
		ObjectMeta: apis.ObjectMeta{
			Name:      Host1,
			Namespace: Default,
			UID:       uid1,
		},
	}
	context.addNode(&node)
	err := waitForNodeAcceptedEvent(recorder)
	assert.NilError(t, err, "node accepted event was not sent")

	eventRecords := make([]*si.EventRecord, 0)
	message := "node_related_message"
	eventRecords = append(eventRecords, &si.EventRecord{
		Type:              si.EventRecord_NODE,
		EventChangeType:   si.EventRecord_ADD,
		EventChangeDetail: si.EventRecord_DETAILS_NONE,
		ObjectID:          Host1,
		Message:           message,
	})
	context.PublishEvents(eventRecords)

	// check that the event has been published
	err = utils.WaitForCondition(func() bool {
		for {
			select {
			case event := <-recorder.Events:
				log.Log(log.Test).Info(event)
				if strings.Contains(event, message) {
					return true
				}
			default:
				return false
			}
		}
	}, 10*time.Millisecond, time.Second)
	assert.NilError(t, err, "event should have been emitted")
}

func TestFilteredEventsNotPublished(t *testing.T) {
	recorder := k8sEvents.NewFakeRecorder(1024)
	events.SetRecorder(recorder)
	defer events.SetRecorder(events.NewMockedRecorder())

	context, apiProvider := initContextAndAPIProviderForTest()
	dispatcher.Start()
	defer dispatcher.UnregisterAllEventHandlers()
	defer dispatcher.Stop()

	apiProvider.MockSchedulerAPIUpdateNodeFn(func(request *si.NodeRequest) error {
		for _, node := range request.Nodes {
			dispatcher.Dispatch(CachedSchedulerNodeEvent{
				NodeID: node.NodeID,
				Event:  NodeAccepted,
			})
		}
		return nil
	})

	node := v1.Node{
		ObjectMeta: apis.ObjectMeta{
			Name:      Host1,
			Namespace: Default,
			UID:       uid1,
		},
	}
	context.addNode(&node)
	err := waitForNodeAcceptedEvent(recorder)
	assert.NilError(t, err, "node accepted event was not sent")

	eventRecords := make([]*si.EventRecord, 6)
	eventRecords[0] = &si.EventRecord{
		Type:              si.EventRecord_NODE,
		EventChangeType:   si.EventRecord_SET,
		EventChangeDetail: si.EventRecord_NODE_SCHEDULABLE,
		ObjectID:          Host1,
		Message:           "",
	}
	eventRecords[1] = &si.EventRecord{
		Type:              si.EventRecord_NODE,
		EventChangeType:   si.EventRecord_SET,
		EventChangeDetail: si.EventRecord_NODE_OCCUPIED,
		ObjectID:          Host1,
		Message:           "",
	}
	eventRecords[2] = &si.EventRecord{
		Type:              si.EventRecord_NODE,
		EventChangeType:   si.EventRecord_SET,
		EventChangeDetail: si.EventRecord_NODE_CAPACITY,
		ObjectID:          Host1,
		Message:           "",
	}
	eventRecords[3] = &si.EventRecord{
		Type:              si.EventRecord_NODE,
		EventChangeType:   si.EventRecord_ADD,
		EventChangeDetail: si.EventRecord_NODE_ALLOC,
		ObjectID:          Host1,
		Message:           "",
	}
	eventRecords[4] = &si.EventRecord{
		Type:              si.EventRecord_APP,
		EventChangeType:   si.EventRecord_ADD,
		EventChangeDetail: si.EventRecord_APP_RUNNING,
		ObjectID:          "app-1",
		Message:           "",
	}
	eventRecords[5] = &si.EventRecord{
		Type:              si.EventRecord_QUEUE,
		EventChangeType:   si.EventRecord_ADD,
		EventChangeDetail: si.EventRecord_DETAILS_NONE,
		ObjectID:          "root.test",
		Message:           "",
	}
	context.PublishEvents(eventRecords)

	select {
	case e := <-recorder.Events:
		t.Errorf("received an unexpected event %s", e)
	default:
	}
}

func TestPublishEventsWithNotExistingAsk(t *testing.T) {
	recorder := k8sEvents.NewFakeRecorder(1024)
	events.SetRecorder(recorder)
	defer events.SetRecorder(events.NewMockedRecorder())

	context := initContextForTest()
	context.AddApplication(&AddApplicationRequest{
		Metadata: ApplicationMetadata{
			ApplicationID: "app_event_12",
			QueueName:     queueNameA,
			User:          testUser,
			Tags:          nil,
		},
	})
	eventRecords := make([]*si.EventRecord, 0)
	message := "event_related_text_msg"
	eventRecords = append(eventRecords, &si.EventRecord{
		Type:        si.EventRecord_REQUEST,
		ObjectID:    taskUnknown,
		ReferenceID: "app_event_12",
		Message:     message,
	})
	context.PublishEvents(eventRecords)

	// check that the event has not been published
	err := utils.WaitForCondition(func() bool {
		for {
			select {
			case event := <-recorder.Events:
				if strings.Contains(event, message) {
					return false
				}
			default:
				return true
			}
		}
	}, 10*time.Millisecond, time.Second)
	assert.NilError(t, err, "event should not have been published if the pod does not exist")
}

func TestPublishEventsCorrectly(t *testing.T) {
	recorder := k8sEvents.NewFakeRecorder(1024)
	events.SetRecorder(recorder)
	defer events.SetRecorder(events.NewMockedRecorder())

	context := initContextForTest()

	// create fake application and task
	context.AddApplication(&AddApplicationRequest{
		Metadata: ApplicationMetadata{
			ApplicationID: appID1,
			QueueName:     queueNameA,
			User:          testUser,
			Tags:          nil,
		},
	})
	context.AddTask(&AddTaskRequest{
		Metadata: TaskMetadata{
			ApplicationID: appID1,
			TaskID:        taskUID1,
			Pod:           &v1.Pod{},
		},
	})

	// create an event belonging to that task
	eventRecords := make([]*si.EventRecord, 0)
	message := "event_related_message"
	eventRecords = append(eventRecords, &si.EventRecord{
		Type:        si.EventRecord_REQUEST,
		ObjectID:    taskUID1,
		ReferenceID: appID1,
		Message:     message,
	})
	context.PublishEvents(eventRecords)

	// check that the event has been published
	err := utils.WaitForCondition(func() bool {
		for {
			select {
			case event := <-recorder.Events:
				if strings.Contains(event, message) {
					return true
				}
			default:
				return false
			}
		}
	}, 10*time.Millisecond, time.Second)
	assert.NilError(t, err, "event should have been emitted")
}

//nolint:funlen
func TestAddApplicationsWithTags(t *testing.T) {
	context := initContextForTest()

	lister, ok := context.apiProvider.GetAPIs().NamespaceInformer.Lister().(*test.MockNamespaceLister)
	if !ok {
		t.Fatalf("could not mock NamespaceLister")
	}

	// set up namespaces
	ns1 := v1.Namespace{
		ObjectMeta: apis.ObjectMeta{
			Name: "test1",
			Annotations: map[string]string{
				constants.DomainYuniKorn + "namespace.max.memory": "256M",
			},
		},
	}
	lister.Add(&ns1)
	ns2 := v1.Namespace{
		ObjectMeta: apis.ObjectMeta{
			Name: "test2",
			Annotations: map[string]string{
				constants.NamespaceQuota:                 "{\"cpu\": \"1\", \"memory\": \"256M\", \"nvidia.com/gpu\": \"1\"}",
				constants.DomainYuniKorn + "parentqueue": "root.test",
				constants.NamespaceGuaranteed:            "{\"cpu\": \"1\", \"memory\": \"256M\", \"nvidia.com/gpu\": \"1\"}",
				constants.NamespaceMaxApps:               "1000",
			},
		},
	}
	lister.Add(&ns2)

	// add application with empty namespace
	context.AddApplication(&AddApplicationRequest{
		Metadata: ApplicationMetadata{
			ApplicationID: appID1,
			QueueName:     queueNameA,
			User:          testUser,
			Tags: map[string]string{
				constants.AppTagNamespace: "",
			},
		},
	})

	// add application with non-existing namespace
	context.AddApplication(&AddApplicationRequest{
		Metadata: ApplicationMetadata{
			ApplicationID: appID2,
			QueueName:     queueNameA,
			User:          testUser,
			Tags: map[string]string{
				constants.AppTagNamespace: "non-existing",
			},
		},
	})

	// add application with unannotated namespace
	context.AddApplication(&AddApplicationRequest{
		Metadata: ApplicationMetadata{
			ApplicationID: appID3,
			QueueName:     queueNameA,
			User:          testUser,
			Tags: map[string]string{
				constants.AppTagNamespace: "test1",
			},
		},
	})

	// add application with annotated namespace
	request := &AddApplicationRequest{
		Metadata: ApplicationMetadata{
			ApplicationID: appID4,
			QueueName:     queueNameA,
			User:          testUser,
			Tags: map[string]string{
				constants.AppTagNamespace: "test2",
			},
		},
	}
	context.AddApplication(request)

	// check that request has additional annotations
	quotaStr, ok := request.Metadata.Tags[siCommon.AppTagNamespaceResourceQuota]
	if !ok {
		t.Fatalf("resource quota tag is not updated from the namespace")
	}
	quotaRes := si.Resource{}
	if err := json.Unmarshal([]byte(quotaStr), &quotaRes); err == nil {
		if quotaRes.Resources == nil || quotaRes.Resources["memory"] == nil || quotaRes.Resources["vcore"] == nil || quotaRes.Resources["nvidia.com/gpu"] == nil {
			t.Fatalf("could not find parsed quota resource from annotation")
		}
		assert.Equal(t, quotaRes.Resources["memory"].Value, int64(256*1000*1000))
		assert.Equal(t, quotaRes.Resources["vcore"].Value, int64(1000))
		assert.Equal(t, quotaRes.Resources["nvidia.com/gpu"].Value, int64(1))
	} else {
		t.Fatalf("resource parsing failed")
	}

	guaranteedStr, ok := request.Metadata.Tags[siCommon.AppTagNamespaceResourceGuaranteed]
	if !ok {
		t.Fatalf("resource guaranteed tag is not updated from the namespace")
	}

	guaranteedRes := si.Resource{}
	if err := json.Unmarshal([]byte(guaranteedStr), &guaranteedRes); err == nil {
		if guaranteedRes.Resources == nil || guaranteedRes.Resources["memory"] == nil || guaranteedRes.Resources["nvidia.com/gpu"] == nil || guaranteedRes.Resources["vcore"] == nil {
			t.Fatalf("could not find parsed guaranteed resource from annotation")
		}
		assert.Equal(t, quotaRes.Resources["memory"].Value, int64(256*1000*1000))
		assert.Equal(t, quotaRes.Resources["vcore"].Value, int64(1000))
		assert.Equal(t, quotaRes.Resources["nvidia.com/gpu"].Value, int64(1))
	} else {
		t.Fatalf("resource parsing failed")
	}

	maxApps, ok := request.Metadata.Tags[siCommon.AppTagNamespaceResourceMaxApps]
	if !ok {
		t.Fatalf("max apps tag is not updated from the namespace")
	}
	assert.Equal(t, maxApps, "1000")

	parentQueue, ok := request.Metadata.Tags[constants.AppTagNamespaceParentQueue]
	if !ok {
		t.Fatalf("parent queue tag is not updated from the namespace")
	}
	assert.Equal(t, parentQueue, "root.test")

	// add application with annotated namespace to check the old quota annotation
	request = &AddApplicationRequest{
		Metadata: ApplicationMetadata{
			ApplicationID: appID5,
			QueueName:     queueNameA,
			User:          testUser,
			Tags: map[string]string{
				constants.AppTagNamespace: "test1",
			},
		},
	}
	context.AddApplication(request)

	// check that request has additional annotations
	quotaStr, ok = request.Metadata.Tags[siCommon.AppTagNamespaceResourceQuota]
	if !ok {
		t.Fatalf("resource quota tag is not updated from the namespace")
	}
	quotaRes = si.Resource{}
	if err := json.Unmarshal([]byte(quotaStr), &quotaRes); err == nil {
		if quotaRes.Resources == nil || quotaRes.Resources["memory"] == nil {
			t.Fatalf("could not find parsed memory resource from annotation")
		}
		assert.Equal(t, quotaRes.Resources["memory"].Value, int64(256*1000*1000))
	} else {
		t.Fatalf("resource parsing failed")
	}
}

func TestGetStateDump(t *testing.T) {
	context := initContextForTest()

	pod1 := &v1.Pod{
		TypeMeta: apis.TypeMeta{
			Kind:       kindPod,
			APIVersion: "v1",
		},
		ObjectMeta: apis.ObjectMeta{
			Namespace: Default,
			Name:      appID1,
			UID:       uid1,
			Annotations: map[string]string{
				constants.AnnotationApplicationID: appID1,
			},
		},
		Spec: v1.PodSpec{SchedulerName: yunikorn},
	}
	context.AddPod(pod1)

	stateDumpStr, err := context.GetStateDump()
	assert.NilError(t, err, "error during state dump")
	var stateDump = make(map[string]any)
	err = json.Unmarshal([]byte(stateDumpStr), &stateDump)
	assert.NilError(t, err, "unable to parse state dump")

	cacheObj, ok := stateDump["cache"]
	assert.Assert(t, ok, "cache not found")
	cache, ok := cacheObj.(map[string]any)
	assert.Assert(t, ok, "unable to cast cache")

	podsObj, ok := cache["pods"]
	assert.Assert(t, ok, "pods not found")
	pods, ok := podsObj.(map[string]any)
	assert.Assert(t, ok, "unable to cast pods")

	podObj, ok := pods["default/app00001"]
	assert.Assert(t, ok, "pod not found")
	pod, ok := podObj.(map[string]any)
	assert.Assert(t, ok, "unable to cast pod")

	uidObj, ok := pod["uid"]
	assert.Assert(t, ok, "uid not found")
	uid, ok := uidObj.(string)
	assert.Assert(t, ok, "Unable to cast uid")

	assert.Equal(t, string(pod1.UID), uid, "wrong uid")
}

func TestFilterPriorityClasses(t *testing.T) {
	context := initContextForTest()
	policy := v1.PreemptLowerPriority
	pc := &schedulingv1.PriorityClass{
		ObjectMeta: apis.ObjectMeta{
			Name: "pc-test",
		},
		Value:            100,
		GlobalDefault:    false,
		PreemptionPolicy: &policy,
	}

	assert.Check(t, !context.filterPriorityClasses(nil), "nil object was allowed")
	assert.Check(t, !context.filterPriorityClasses("test"), "non-pc class was allowed")
	assert.Check(t, context.filterPriorityClasses(pc), "pc was ignored")
}

func TestAddPriorityClass(t *testing.T) {
	context := initContextForTest()
	policy := v1.PreemptLowerPriority
	pc := &schedulingv1.PriorityClass{
		ObjectMeta: apis.ObjectMeta{
			Name: "pc-test",
		},
		Value:            100,
		GlobalDefault:    false,
		PreemptionPolicy: &policy,
	}
	context.addPriorityClass(pc)
	result := context.schedulerCache.GetPriorityClass("pc-test")
	assert.Assert(t, result != nil)
	assert.Equal(t, result.Value, int32(100))
}

func TestUpdatePriorityClass(t *testing.T) {
	context := initContextForTest()
	policy := v1.PreemptLowerPriority
	pc := &schedulingv1.PriorityClass{
		ObjectMeta: apis.ObjectMeta{
			Name: "pc-test",
		},
		Value:            100,
		GlobalDefault:    false,
		PreemptionPolicy: &policy,
	}
	policy2 := v1.PreemptNever
	pc2 := &schedulingv1.PriorityClass{
		ObjectMeta: apis.ObjectMeta{
			Name: "pc-test",
		},
		Value:            200,
		GlobalDefault:    false,
		PreemptionPolicy: &policy2,
	}

	context.addPriorityClass(pc)
	context.updatePriorityClass(pc, pc2)
	result := context.schedulerCache.GetPriorityClass("pc-test")
	assert.Assert(t, result != nil)
	assert.Equal(t, result.Value, int32(200))
}

func TestDeletePriorityClass(t *testing.T) {
	context := initContextForTest()
	policy := v1.PreemptLowerPriority
	pc := &schedulingv1.PriorityClass{
		ObjectMeta: apis.ObjectMeta{
			Name: "pc-test",
		},
		Value:            100,
		GlobalDefault:    false,
		PreemptionPolicy: &policy,
	}

	context.addPriorityClass(pc)
	result := context.schedulerCache.GetPriorityClass("pc-test")
	assert.Assert(t, result != nil)
	context.deletePriorityClass(pc)
	result = context.schedulerCache.GetPriorityClass("pc-test")
	assert.Assert(t, result == nil)
}

func TestCtxUpdatePodCondition(t *testing.T) {
	condition := v1.PodCondition{
		Type:   v1.ContainersReady,
		Status: v1.ConditionTrue,
	}
	pod := &v1.Pod{
		TypeMeta: apis.TypeMeta{
			Kind:       kindPod,
			APIVersion: "v1",
		},
		ObjectMeta: apis.ObjectMeta{
			Name: "pod-test-00001",
		},
		Status: v1.PodStatus{
			Phase: v1.PodPending,
			Conditions: []v1.PodCondition{
				condition,
			},
		},
	}
	context := initContextForTest()
	context.AddApplication(&AddApplicationRequest{
		Metadata: ApplicationMetadata{
			ApplicationID: appID1,
			QueueName:     queueNameA,
			User:          testUser,
			Tags:          nil,
		},
	})
	task := context.AddTask(&AddTaskRequest{ //nolint:errcheck
		Metadata: TaskMetadata{
			ApplicationID: appID1,
			TaskID:        taskUID1,
			Pod:           pod,
		},
	})

	// task state is not Scheduling
	updated := context.updatePodCondition(t.Context(), task, &condition)
	assert.Equal(t, false, updated)

	// no update
	task.sm.SetState(TaskStates().Scheduling)
	updated = context.updatePodCondition(t.Context(), task, &condition)
	assert.Equal(t, false, updated)

	// update status
	condition.Status = v1.ConditionFalse
	updated = context.updatePodCondition(t.Context(), task, &condition)
	assert.Equal(t, true, updated)
}

func TestGetExistingAllocation(t *testing.T) {
	pod := &v1.Pod{
		TypeMeta: apis.TypeMeta{
			Kind:       kindPod,
			APIVersion: "v1",
		},
		ObjectMeta: apis.ObjectMeta{
			Name:      "pod00001",
			Namespace: Default,
			UID:       "UID-POD-00001",
			Labels: map[string]string{
				"applicationId": appID1,
				"queue":         queueNameA,
			},
		},
		Spec: v1.PodSpec{
			SchedulerName: constants.SchedulerName,
			NodeName:      "allocated-node",
		},
		Status: v1.PodStatus{
			Phase: v1.PodPending,
		},
	}

	// verifies the existing allocation is correctly returned
	alloc := getExistingAllocation(pod)
	assert.Equal(t, alloc.ApplicationID, appID1)
	assert.Equal(t, alloc.AllocationKey, string(pod.UID))
	assert.Equal(t, alloc.NodeID, "allocated-node")
}

//nolint:funlen
func TestInitializeState(t *testing.T) {
	context, apiProvider := initContextAndAPIProviderForTest()
	apiProvider.RunEventHandler()
	pcLister, ok := apiProvider.GetAPIs().PriorityClassInformer.Lister().(*test.MockPriorityClassLister)
	assert.Assert(t, ok, "unable to get mock priority class lister")
	nodeLister, ok := apiProvider.GetAPIs().NodeInformer.Lister().(*test.NodeListerMock)
	assert.Assert(t, ok, "unable to get mock node lister")
	podLister, ok := apiProvider.GetAPIs().PodInformer.Lister().(*test.PodListerMock)
	assert.Assert(t, ok, "unable to get mock pod lister")

	dispatcher.Start()
	defer dispatcher.UnregisterAllEventHandlers()
	defer dispatcher.Stop()

	apiProvider.MockSchedulerAPIUpdateNodeFn(func(request *si.NodeRequest) error {
		for _, node := range request.Nodes {
			dispatcher.Dispatch(CachedSchedulerNodeEvent{
				NodeID: node.NodeID,
				Event:  NodeAccepted,
			})
		}
		return nil
	})

	// add a preemption policy
	policy := v1.PreemptLowerPriority
	pcLister.Add(&schedulingv1.PriorityClass{
		ObjectMeta: apis.ObjectMeta{
			Name: "preempt-lower-1000",
			Annotations: map[string]string{
				constants.AnnotationAllowPreemption: constants.True,
			},
		},
		Value:            1000,
		PreemptionPolicy: &policy,
	})

	// add a test node
	nodeLister.AddNode(nodeForTest(nodeName1, "10G", "4"))

	// add a pending non-yunikorn pod
	foreignPending := foreignPod("foreignPending", "1G", "500m")
	foreignPending.Status.Phase = v1.PodPending
	podLister.AddPod(foreignPending)

	// add a running non-yunikorn pod
	foreignRunning := foreignPod("foreignRunning", "2G", "1500m")
	foreignRunning.Status.Phase = v1.PodRunning
	foreignRunning.Spec.NodeName = nodeName1
	podLister.AddPod(foreignRunning)

	// add a pending yunikorn-managed pod
	pending := newPodHelper("pending", Default, podName1, "", appID1, v1.PodPending)
	pending.Spec.Containers = []v1.Container{{
		Resources: v1.ResourceRequirements{
			Requests: v1.ResourceList{
				"memory": resource.MustParse("1G"),
				"cpu":    resource.MustParse("500m"),
			},
		},
	}}

	podLister.AddPod(pending)

	// add a running yunikorn-managed pod
	running := newPodHelper("running", Default, podName2, nodeName1, appID2, v1.PodRunning)
	running.Spec.Containers = []v1.Container{{
		Resources: v1.ResourceRequirements{
			Requests: v1.ResourceList{
				"memory": resource.MustParse("2G"),
				"cpu":    resource.MustParse("1"),
			},
		},
	}}
	podLister.AddPod(running)

	// add an orphaned yunikorn-managed pod
	orphaned := newPodHelper("running", Default, podName3, nodeName2, appID3, v1.PodRunning)
	orphaned.Spec.Containers = []v1.Container{{
		Resources: v1.ResourceRequirements{
			Requests: v1.ResourceList{
				"memory": resource.MustParse("3G"),
				"cpu":    resource.MustParse("300m"),
			},
		},
	}}
	podLister.AddPod(orphaned)
	// add an orphan foreign pod
	orphanForeign := newPodHelper(podForeignName, Default, podForeignUID, nodeName2, "", v1.PodRunning)
	orphanForeign.Spec.SchedulerName = ""
	podLister.AddPod(orphanForeign)

	err := context.InitializeState()
	assert.NilError(t, err, "InitializeState failed")

	// verify that priorityclass was added to cache
	pc := context.schedulerCache.GetPriorityClass("preempt-lower-1000")
	assert.Assert(t, pc != nil, "priorityClass not found")
	assert.Equal(t, pc.Value, int32(1000), "wrong priority value")
	assert.Equal(t, *pc.PreemptionPolicy, policy, "wrong preemption policy")
	assert.Equal(t, pc.Annotations[constants.AnnotationAllowPreemption], constants.True, "wrong allow-preemption value")

	// check that pod orphan status is correct
	assert.Check(t, !context.schedulerCache.IsPodOrphaned(podName1), "pod1 should not be orphaned")
	assert.Check(t, !context.schedulerCache.IsPodOrphaned(podName2), "pod2 should not be orphaned")
	assert.Check(t, context.schedulerCache.IsPodOrphaned(podName3), "pod3 should be orphaned")
	assert.Check(t, context.schedulerCache.IsPodOrphaned(podForeignUID), "foreign pod should be orphaned")
	assert.Check(t, context.schedulerCache.GetPod("foreignRunning") != nil, "foreign running pod is not in the cache")
	assert.Check(t, context.schedulerCache.GetPod("foreignPending") == nil, "foreign pending pod should not be in the cache")
	assert.Check(t, !context.schedulerCache.IsPodOrphaned("foreignRunning"), "foreign running pod should not be orphaned")

	// pod1 is pending
	task1 := context.getTask(appID1, podName1)
	assert.Assert(t, task1 != nil, "pod1 not found")
	assert.Equal(t, task1.pod.Spec.NodeName, "", "wrong node for pod1")

	// pod 2 is running
	task2 := context.getTask(appID2, podName2)
	assert.Assert(t, task2 != nil, "pod2 not found")
	assert.Equal(t, task2.pod.Spec.NodeName, nodeName1, "wrong node for pod2")

	// pod3 is an orphan, should not be found
	task3 := context.getTask(appID3, podName3)
	assert.Assert(t, task3 == nil, "pod3 was found")
}

func TestInitializeStateDoesNotEnableCordonedNodes(t *testing.T) {
	context, apiProvider := initContextAndAPIProviderForTest()
	apiProvider.RunEventHandler()
	nodeLister, ok := apiProvider.GetAPIs().NodeInformer.Lister().(*test.NodeListerMock)
	assert.Assert(t, ok, "unable to get mock node lister")

	dispatcher.Start()
	defer dispatcher.UnregisterAllEventHandlers()
	defer dispatcher.Stop()

	actionsByNode := make(map[string][]si.NodeInfo_ActionFromRM)
	apiProvider.MockSchedulerAPIUpdateNodeFn(func(request *si.NodeRequest) error {
		for _, node := range request.Nodes {
			actionsByNode[node.NodeID] = append(actionsByNode[node.NodeID], node.Action)
			if node.Action == si.NodeInfo_CREATE_DRAIN {
				dispatcher.Dispatch(CachedSchedulerNodeEvent{
					NodeID: node.NodeID,
					Event:  NodeAccepted,
				})
			}
		}
		return nil
	})

	schedulableNode := nodeForTest(nodeName1, "10G", "4")
	cordonedNode := nodeForTest(nodeName2, "10G", "4")
	cordonedNode.Spec.Unschedulable = true
	nodeLister.AddNode(schedulableNode)
	nodeLister.AddNode(cordonedNode)

	err := context.InitializeState()
	assert.NilError(t, err, "InitializeState failed")

	assert.Assert(t, context.schedulerCache.GetNode(nodeName1) != nil, "schedulable node was not cached")
	assert.Assert(t, context.schedulerCache.GetNode(nodeName2) != nil, "cordoned node was not cached")

	cordonedActions := actionsByNode[nodeName2]
	assert.Equal(t, len(cordonedActions), 1)
	assert.Equal(t, cordonedActions[0], si.NodeInfo_CREATE_DRAIN)
}

func TestPodAdoption(t *testing.T) {
	ctx, apiProvider := initContextAndAPIProviderForTest()
	dispatcher.Start()
	defer dispatcher.UnregisterAllEventHandlers()
	defer dispatcher.Stop()
	apiProvider.MockSchedulerAPIUpdateNodeFn(func(request *si.NodeRequest) error {
		for _, node := range request.Nodes {
			dispatcher.Dispatch(CachedSchedulerNodeEvent{
				NodeID: node.NodeID,
				Event:  NodeAccepted,
			})
		}
		return nil
	})

	// add pods w/o node & check orphan status
	pod1 := newPodHelper(podName1, namespace, pod1UID, Host1, appID, v1.PodRunning)
	pod2 := newPodHelper(podForeignName, namespace, podForeignUID, Host1, "", v1.PodRunning)
	pod2.Spec.SchedulerName = ""
	ctx.AddPod(pod1)
	ctx.AddPod(pod2)
	assert.Assert(t, ctx.schedulerCache.IsPodOrphaned(pod1UID), "Yunikorn pod is not orphan")
	assert.Assert(t, ctx.schedulerCache.IsPodOrphaned(podForeignUID), "foreign pod is not orphan")

	// add node
	node := v1.Node{
		ObjectMeta: apis.ObjectMeta{
			Name:      Host1,
			Namespace: Default,
			UID:       uid1,
		},
	}
	ctx.addNode(&node)

	// check that node has adopted the pods
	assert.Assert(t, !ctx.schedulerCache.IsPodOrphaned(pod1UID), "Yunikorn pod has not been adopted")
	assert.Assert(t, !ctx.schedulerCache.IsPodOrphaned(podForeignUID), "foreign pod has not been adopted")
}

func TestPodAdoptionRestoresAllocation(t *testing.T) {
	testCases := []struct {
		name      string
		taskState string
		restored  bool
	}{
		{"New", TaskStates().New, false},
		{"Scheduling", TaskStates().Scheduling, false},
		{"Allocated", TaskStates().Allocated, true},
		{"Bound", TaskStates().Bound, true},
		{"Completed", TaskStates().Completed, false},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			ctx, apiProvider := initContextAndAPIProviderForTest()
			dispatcher.Start()
			defer dispatcher.UnregisterAllEventHandlers()
			defer dispatcher.Stop()

			// requests sent to the core in order
			requests := make([]string, 0)
			apiProvider.MockSchedulerAPIUpdateNodeFn(func(request *si.NodeRequest) error {
				for _, node := range request.Nodes {
					requests = append(requests, node.Action.String())
					if node.Action == si.NodeInfo_CREATE_DRAIN {
						dispatcher.Dispatch(CachedSchedulerNodeEvent{
							NodeID: node.NodeID,
							Event:  NodeAccepted,
						})
					}
				}
				return nil
			})
			apiProvider.MockSchedulerAPIUpdateAllocationFn(func(request *si.AllocationRequest) error {
				for _, alloc := range request.Allocations {
					requests = append(requests, fmt.Sprintf("allocate %s on %s", alloc.AllocationKey, alloc.NodeID))
				}
				return nil
			})

			node := nodeForTest(Host1, "10G", "10")
			ctx.addNode(node)
			ctx.AddPod(newPodHelper(podName1, namespace, pod1UID, Host1, appID, v1.PodRunning))
			task := ctx.getTask(appID, pod1UID)
			assert.Assert(t, task != nil, "task was not created")
			task.sm.SetState(tc.taskState)

			// the core removes the allocation with the node, and the pod keeps running
			ctx.deleteNode(node)
			assert.Assert(t, ctx.schedulerCache.IsPodOrphaned(pod1UID), "pod was not orphaned")

			requests = requests[:0]
			ctx.addNode(node)
			assert.Assert(t, !ctx.schedulerCache.IsPodOrphaned(pod1UID), "pod was not adopted")
			expected := []string{si.NodeInfo_CREATE_DRAIN.String()}
			if tc.restored {
				// restored before the node becomes schedulable
				expected = append(expected, fmt.Sprintf("allocate %s on %s", pod1UID, Host1))
			}
			expected = append(expected, si.NodeInfo_DRAIN_TO_SCHEDULABLE.String())
			assert.DeepEqual(t, requests, expected)
		})
	}
}

func TestOrphanPodUpdate(t *testing.T) {
	ctx, apiProvider := initContextAndAPIProviderForTest()
	dispatcher.Start()
	defer dispatcher.UnregisterAllEventHandlers()
	defer dispatcher.Stop()
	var update atomic.Bool
	apiProvider.MockSchedulerAPIUpdateAllocationFn(func(request *si.AllocationRequest) error {
		update.Store(true)
		return nil
	})

	// add pods w/o node & check orphan status
	pod1 := newPodHelper(podName1, namespace, pod1UID, Host1, appID, v1.PodPending)
	pod2 := newPodHelper(podForeignName, namespace, podForeignUID, Host1, "", v1.PodPending)
	pod2.Spec.SchedulerName = ""
	ctx.AddPod(pod1)
	ctx.AddPod(pod2)
	assert.Assert(t, ctx.schedulerCache.IsPodOrphaned(pod1UID), "Yunikorn pod is not orphan")
	assert.Assert(t, ctx.schedulerCache.IsPodOrphaned(podForeignUID), "foreign pod is not orphan")
	assert.Assert(t, ctx.getApplication(appID) == nil)

	// update orphan pods
	pod1Upd := pod1.DeepCopy()
	pod1Upd.Status.Phase = v1.PodRunning
	pod2Upd := pod2.DeepCopy()
	pod2Upd.Status.Phase = v1.PodRunning

	ctx.UpdatePod(pod1, pod1Upd)
	assert.Assert(t, ctx.getApplication(appID) == nil)
	assert.Assert(t, ctx.schedulerCache.IsPodOrphaned(pod1UID), "Yunikorn pod is not orphan after update")
	assert.Equal(t, v1.PodRunning, ctx.schedulerCache.GetPod(pod1UID).Status.Phase, "pod has not been updated in the cache")
	assert.Assert(t, !update.Load(), "allocation update has been triggered for Yunikorn orphan pod")

	ctx.UpdatePod(pod2, pod2Upd)
	assert.Assert(t, ctx.schedulerCache.IsPodOrphaned(podForeignUID), "foreign pod is not orphan after update")
	assert.Equal(t, v1.PodRunning, ctx.schedulerCache.GetPod(podForeignUID).Status.Phase, "foreign pod has not been updated in the cache")
	assert.Assert(t, !update.Load(), "allocation update has been triggered for foreign orphan pod")
}

func TestOrphanPodDelete(t *testing.T) {
	ctx, apiProvider := initContextAndAPIProviderForTest()
	dispatcher.Start()
	defer dispatcher.UnregisterAllEventHandlers()
	defer dispatcher.Stop()
	var taskEventSent atomic.Bool
	dispatcher.RegisterEventHandler("TestTaskHandler", dispatcher.EventTypeTask, func(obj any) {
		taskEventSent.Store(true)
	})
	var request *si.AllocationRequest
	apiProvider.MockSchedulerAPIUpdateAllocationFn(func(r *si.AllocationRequest) error {
		request = r
		return nil
	})
	apiProvider.MockSchedulerAPIUpdateNodeFn(func(request *si.NodeRequest) error {
		for _, node := range request.Nodes {
			dispatcher.Dispatch(CachedSchedulerNodeEvent{
				NodeID: node.NodeID,
				Event:  NodeAccepted,
			})
		}
		return nil
	})

	// add pods w/o node & check orphan status
	pod1 := newPodHelper(podName1, namespace, pod1UID, Host1, appID, v1.PodPending)
	pod2 := newPodHelper(podForeignName, namespace, podForeignUID, Host1, "", v1.PodPending)
	pod2.Spec.SchedulerName = ""
	ctx.AddPod(pod1)
	ctx.AddPod(pod2)
	assert.Assert(t, ctx.schedulerCache.IsPodOrphaned(pod1UID), "Yunikorn pod is not orphan")
	assert.Assert(t, ctx.schedulerCache.IsPodOrphaned(podForeignUID), "foreign pod is not orphan")
	assert.Assert(t, ctx.getApplication(appID) == nil)

	// add a node with pod - this creates the application object
	node := v1.Node{
		ObjectMeta: apis.ObjectMeta{
			Name:      Host2,
			Namespace: Default,
			UID:       uid1,
		},
	}
	ctx.addNode(&node)
	pod3 := newPodHelper(podName2, namespace, pod2UID, Host2, appID, v1.PodPending)
	ctx.AddPod(pod3)
	assert.Assert(t, !ctx.schedulerCache.IsPodOrphaned(pod2UID), "Yunikorn pod is orphan")
	assert.Assert(t, ctx.getApplication(appID) != nil)

	// delete orphan YK pod
	ctx.DeletePod(pod1)
	err := utils.WaitForCondition(taskEventSent.Load, 100*time.Millisecond, time.Second)
	assert.NilError(t, err)

	// delete foreign pod
	ctx.DeletePod(pod2)
	assert.Assert(t, request != nil)
	assert.Assert(t, request.Releases != nil)
	assert.Equal(t, 1, len(request.Releases.AllocationsToRelease))
	assert.Equal(t, podForeignUID, request.Releases.AllocationsToRelease[0].AllocationKey)
}

func TestTaskRemoveOnCompletion(t *testing.T) {
	context := initContextForTest()
	dispatcher.Start()
	dispatcher.RegisterEventHandler("TestAppHandler", dispatcher.EventTypeApp, context.ApplicationEventHandler())
	dispatcher.RegisterEventHandler("TestTaskHandler", dispatcher.EventTypeTask, context.TaskEventHandler())
	defer dispatcher.UnregisterAllEventHandlers()
	defer dispatcher.Stop()

	app := context.AddApplication(&AddApplicationRequest{
		Metadata: ApplicationMetadata{
			ApplicationID: appID,
			QueueName:     queue,
			User:          testUser,
			Tags:          nil,
		},
	})

	task := context.AddTask(&AddTaskRequest{
		Metadata: TaskMetadata{
			ApplicationID: appID,
			TaskID:        taskUID1,
			Pod:           newPodHelper(podName1, namespace, pod1UID, fakeNodeName, appID, v1.PodRunning),
		},
	})

	// task gets scheduled
	app.SetState("Running")
	app.Schedule()
	err := utils.WaitForCondition(func() bool {
		return task.GetTaskState() == TaskStates().Scheduling
	}, 100*time.Millisecond, time.Second)
	assert.NilError(t, err)

	// mark completion
	context.notifyTaskComplete(app, taskUID1)
	err = utils.WaitForCondition(func() bool {
		return task.GetTaskState() == TaskStates().Completed
	}, 100*time.Millisecond, time.Second)
	assert.NilError(t, err)

	// check removal
	app.Schedule()
	appTask := app.GetTask(taskUID1)
	assert.Assert(t, appTask == nil)
}

func TestAssumePod(t *testing.T) {
	context := initAssumePodTest(test.NewVolumeBinderMock())
	defer dispatcher.UnregisterAllEventHandlers()
	defer dispatcher.Stop()

	err := context.AssumePod(pod1UID, fakeNodeName)
	assert.NilError(t, err)
	assert.Assert(t, context.schedulerCache.ArePodVolumesAllBound(pod1UID))
	assumedPod := context.schedulerCache.GetPod(pod1UID)
	assert.Assert(t, assumedPod != nil, "pod not found in cache")
	assert.Equal(t, assumedPod.Spec.NodeName, fakeNodeName)
	assert.Assert(t, context.schedulerCache.IsAssumedPod(pod1UID))
}

func TestAssumePod_GetPodVolumeClaimsError(t *testing.T) {
	binder := test.NewVolumeBinderMock()
	const errMsg = "error getting volume claims"
	binder.EnableVolumeClaimsError(errMsg)
	context := initAssumePodTest(binder)
	defer dispatcher.UnregisterAllEventHandlers()
	defer dispatcher.Stop()

	err := context.AssumePod(pod1UID, fakeNodeName)
	assert.Error(t, err, errMsg)
	assert.Assert(t, !context.schedulerCache.IsAssumedPod(pod1UID))
	podInCache := context.schedulerCache.GetPod(pod1UID)
	assert.Assert(t, podInCache != nil, "pod not found in cache")
	assert.Equal(t, podInCache.Spec.NodeName, "", "NodeName in pod spec was set unexpectedly")
}

func TestAssumePod_FindPodVolumesError(t *testing.T) {
	binder := test.NewVolumeBinderMock()
	const errMsg = "error getting pod volumes"
	binder.EnableFindPodVolumesError(errMsg)
	context := initAssumePodTest(binder)
	defer dispatcher.UnregisterAllEventHandlers()
	defer dispatcher.Stop()

	err := context.AssumePod(pod1UID, fakeNodeName)
	assert.Error(t, err, errMsg)
	assert.Assert(t, !context.schedulerCache.IsAssumedPod(pod1UID))
	podInCache := context.schedulerCache.GetPod(pod1UID)
	assert.Assert(t, podInCache != nil, "pod not found in cache")
	assert.Equal(t, podInCache.Spec.NodeName, "", "NodeName in pod spec was set unexpectedly")
}

func TestAssumePod_ConflictingVolumes(t *testing.T) {
	binder := test.NewVolumeBinderMock()
	binder.SetConflictReasons("reason1", "reason2")
	context := initAssumePodTest(binder)
	defer dispatcher.UnregisterAllEventHandlers()
	defer dispatcher.Stop()

	err := context.AssumePod(pod1UID, fakeNodeName)
	assert.Error(t, err, "pod pod1 has conflicting volume claims: reason1, reason2")
	assert.Assert(t, !context.schedulerCache.IsAssumedPod(pod1UID))
	podInCache := context.schedulerCache.GetPod(pod1UID)
	assert.Assert(t, podInCache != nil, "pod not found in cache")
	assert.Equal(t, podInCache.Spec.NodeName, "", "NodeName in pod spec was set unexpectedly")
}

func TestAssumePod_AssumePodVolumesError(t *testing.T) {
	binder := test.NewVolumeBinderMock()
	const errMsg = "error assuming pod volumes"
	binder.SetAssumePodVolumesError(errMsg)
	binder.SetPodVolumes(&volumebinding.PodVolumes{})
	context := initAssumePodTest(binder)
	defer dispatcher.UnregisterAllEventHandlers()
	defer dispatcher.Stop()

	err := context.AssumePod(pod1UID, fakeNodeName)
	assert.Error(t, err, errMsg)
	assert.Assert(t, !context.schedulerCache.IsAssumedPod(pod1UID))
	podInCache := context.schedulerCache.GetPod(pod1UID)
	assert.Assert(t, podInCache != nil, "pod not found in cache")
	assert.Equal(t, podInCache.Spec.NodeName, "", "NodeName in pod spec was set unexpectedly")
	context.revertPodVolumeAssumptions(pod1UID)
	assert.Equal(t, binder.RevertCalledCount(), 0, "no volumes should be kept")
}

func TestAssumePod_PodNotFound(t *testing.T) {
	context := initAssumePodTest(nil)
	defer dispatcher.UnregisterAllEventHandlers()
	defer dispatcher.Stop()

	err := context.AssumePod("nonexisting", fakeNodeName)
	assert.NilError(t, err)
	assert.Assert(t, !context.schedulerCache.IsAssumedPod(pod1UID))
	podInCache := context.schedulerCache.GetPod(pod1UID)
	assert.Assert(t, podInCache != nil)
	assert.Equal(t, podInCache.Spec.NodeName, "", "NodeName in pod spec was set unexpectedly")
}

func TestAssumePod_VolumesNotFullyBound(t *testing.T) {
	binder := test.NewVolumeBinderMock()
	binder.SetAllBound(false)
	context := initAssumePodTest(binder)
	defer dispatcher.UnregisterAllEventHandlers()
	defer dispatcher.Stop()

	err := context.AssumePod(pod1UID, fakeNodeName)
	assert.NilError(t, err)
	assert.Assert(t, !context.schedulerCache.ArePodVolumesAllBound(pod1UID), "volumes should not be reported as fully bound")
	assumedPod := context.schedulerCache.GetPod(pod1UID)
	assert.Assert(t, assumedPod != nil, "pod not found in cache")
	assert.Equal(t, assumedPod.Spec.NodeName, fakeNodeName)
	assert.Assert(t, context.schedulerCache.IsAssumedPod(pod1UID))
}

func TestAssumePod_NodeNotFound(t *testing.T) {
	context := initAssumePodTest(test.NewVolumeBinderMock())
	defer dispatcher.UnregisterAllEventHandlers()
	defer dispatcher.Stop()

	err := context.AssumePod(pod1UID, "nonexistent-node")
	assert.NilError(t, err)
	assert.Assert(t, !context.schedulerCache.IsAssumedPod(pod1UID))
	podInCache := context.schedulerCache.GetPod(pod1UID)
	assert.Assert(t, podInCache != nil, "pod not found in cache")
	assert.Equal(t, podInCache.Spec.NodeName, "", "NodeName in pod spec was set unexpectedly")
}

// TestOriginatorPodAfterRestart Test to ensure originator pod remains same even after restart. After restart, ordering of pods may change which can lead to
// incorrect originator pod selection. Instead of doing actual restart, create a situation where in pods are being processed in any random order.
// For example, placeholders are processed first and then real driver pod.
// Ensure ordering of pods doesn't have any impact on the originator.
func TestOriginatorPodAfterRestart(t *testing.T) {
	context := initContextForTest()
	controller := false
	blockOwnerDeletion := true
	ref := apis.OwnerReference{
		APIVersion:         "v1",
		Kind:               kindPod,
		Name:               "originator-01",
		UID:                uid1,
		Controller:         &controller,
		BlockOwnerDeletion: &blockOwnerDeletion,
	}
	ownerRefs := []apis.OwnerReference{ref}

	// Real driver pod
	pod1 := &v1.Pod{
		TypeMeta: apis.TypeMeta{
			Kind:       kindPod,
			APIVersion: "v1",
		},
		ObjectMeta: apis.ObjectMeta{
			Name: "originator-01",
			UID:  uid1,
			Labels: map[string]string{
				"applicationId": "spark-app-01",
				"queue":         queueNameA,
			},
		},
		Spec: v1.PodSpec{SchedulerName: yunikorn},
	}

	// Placeholder pod 1
	pod2 := &v1.Pod{
		TypeMeta: apis.TypeMeta{
			Kind:       kindPod,
			APIVersion: "v1",
		},
		ObjectMeta: apis.ObjectMeta{
			Name: "placeholder-01",
			UID:  "placeholder-01",
			Labels: map[string]string{
				"applicationId": "spark-app-01",
				"queue":         queueNameA,
			},
			Annotations: map[string]string{
				constants.AnnotationPlaceholderFlag: "true",
				constants.AnnotationTaskGroupName:   "test-group-1",
				constants.AnnotationTaskGroups:      taskGroupInfo,
			},
			OwnerReferences: ownerRefs, // Add owner references because every ph reuse the app placeholder owner references.
		},
		Spec: v1.PodSpec{SchedulerName: yunikorn},
	}

	// Placeholder pod 1
	pod3 := &v1.Pod{
		TypeMeta: apis.TypeMeta{
			Kind:       kindPod,
			APIVersion: "v1",
		},
		ObjectMeta: apis.ObjectMeta{
			Name: "placeholder-02",
			UID:  "placeholder-02",
			Labels: map[string]string{
				"applicationId": "spark-app-01",
				"queue":         queueNameA,
			},
			Annotations: map[string]string{
				constants.AnnotationPlaceholderFlag: "true",
				constants.AnnotationTaskGroupName:   "test-group-1",
				constants.AnnotationTaskGroups:      taskGroupInfo,
			},
			OwnerReferences: ownerRefs, // Add owner references because every ph reuse the app placeholder owner references.
		},
		Spec: v1.PodSpec{SchedulerName: yunikorn},
	}

	// Add the ph pods first and then real driver pod at the last
	context.AddPod(pod3)
	context.AddPod(pod2)
	context.AddPod(pod1)

	app := context.getApplication("spark-app-01")
	assert.Equal(t, app.originatingTask.taskID, uid1)
	assert.Assert(t, app.originatingTask.IsOriginator())
	assert.Equal(t, len(app.GetPlaceHolderTasks()), 2)
	assert.Equal(t, len(app.GetAllocatedTasks()), 0)
}

func initAssumePodTest(binder *test.VolumeBinderMock) *Context {
	context, apiProvider := initContextAndAPIProviderForTest()
	if binder != nil {
		setVolumeBinder(context, binder)
	}
	dispatcher.Start()
	dispatcher.RegisterEventHandler("TestAppHandler", dispatcher.EventTypeApp, context.ApplicationEventHandler())
	dispatcher.RegisterEventHandler("TestTaskHandler", dispatcher.EventTypeTask, context.TaskEventHandler())
	apiProvider.MockSchedulerAPIUpdateNodeFn(func(request *si.NodeRequest) error {
		for _, node := range request.Nodes {
			dispatcher.Dispatch(CachedSchedulerNodeEvent{
				NodeID: node.NodeID,
				Event:  NodeAccepted,
			})
		}
		return nil
	})
	context.AddApplication(&AddApplicationRequest{
		Metadata: ApplicationMetadata{
			ApplicationID: appID,
			QueueName:     queue,
			User:          testUser,
			Tags:          nil,
		},
	})
	pod := newPodHelper(podName1, namespace, pod1UID, "", appID, v1.PodRunning)
	context.AddPod(pod)
	node := v1.Node{
		ObjectMeta: apis.ObjectMeta{
			Name:      fakeNodeName,
			Namespace: Default,
			UID:       uid1,
		},
	}
	context.addNode(&node)

	return context
}

func TestRevertPodVolumeAssumptions(t *testing.T) {
	revert := func(ctx *Context) { ctx.revertPodVolumeAssumptions(pod1UID) }
	deletePod := func(ctx *Context) { ctx.DeletePod(ctx.schedulerCache.GetPod(pod1UID)) }
	terminatePod := func(ctx *Context) {
		ctx.UpdatePod(nil, newPodHelper(podName1, namespace, pod1UID, "", appID, v1.PodFailed))
	}
	forgetAndRevert := func(ctx *Context) {
		ctx.ForgetPod(pod1UID)
		revert(ctx)
	}
	tests := []struct {
		name       string
		assume     bool
		allBound   bool
		action     func(ctx *Context)
		removesPod bool
		reverts    int
	}{
		{name: "volumes assumed", assume: true, action: revert, reverts: 1},
		{name: "volumes all bound", assume: true, allBound: true, action: revert},
		{name: "pod not assumed", action: revert},
		{name: "pod forgotten", assume: true, action: forgetAndRevert, reverts: 1},
		{name: "pod deleted", assume: true, action: deletePod, removesPod: true, reverts: 1},
		{name: "pod terminated", assume: true, action: terminatePod, removesPod: true, reverts: 1},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			podVolumes := &volumebinding.PodVolumes{}
			binder := test.NewVolumeBinderMock()
			binder.SetAllBound(tt.allBound)
			binder.SetPodVolumes(podVolumes)
			context := initAssumePodTest(binder)
			defer dispatcher.UnregisterAllEventHandlers()
			defer dispatcher.Stop()
			appTask := context.getTask(appID, pod1UID)

			if tt.assume {
				assert.NilError(t, context.AssumePod(pod1UID, fakeNodeName))
			}
			// a new lookup would return other volumes
			binder.SetPodVolumes(&volumebinding.PodVolumes{})
			podRemoved := false
			binder.MockRevertAssumedPodVolumesFn(func() { podRemoved = context.schedulerCache.GetPod(pod1UID) == nil })
			tt.action(context)
			assert.Equal(t, binder.RevertCalledCount(), tt.reverts)
			if tt.reverts > 0 {
				assert.Equal(t, binder.RevertedPodVolumes(), podVolumes, "should revert the volumes AssumePod assumed")
				// a bind that finds the volumes gone checks for the pod
				assert.Equal(t, podRemoved, tt.removesPod, "pod removed before the revert")
			}
			// nothing left to revert
			revert(context)
			assert.Equal(t, binder.RevertCalledCount(), tt.reverts)
			if tt.removesPod {
				// consume CompleteTask before stopping the dispatcher so it cannot reach the next test
				err := utils.WaitForCondition(func() bool { return appTask.GetTaskState() == TaskStates().Completed }, 10*time.Millisecond, time.Second)
				assert.NilError(t, err, "CompleteTask was not handled")
			}
		})
	}
}

// initVolumeBindTest returns a context with the k8s volume binder on a fake clientset, one PV and two
// unbound claims, "pvc-static" for that PV and "pvc-dynamic" to provision.
func initVolumeBindTest(t *testing.T, pods ...*v1.Pod) (*Context, *fake.Clientset) {
	objects := []runtime.Object{
		&storagev1.StorageClass{ObjectMeta: apis.ObjectMeta{Name: "static"},
			Provisioner: "kubernetes.io/no-provisioner", VolumeBindingMode: new(storagev1.VolumeBindingWaitForFirstConsumer)},
		&storagev1.StorageClass{ObjectMeta: apis.ObjectMeta{Name: "dynamic"},
			Provisioner: "example.com/csi", VolumeBindingMode: new(storagev1.VolumeBindingWaitForFirstConsumer)},
		&v1.PersistentVolume{
			ObjectMeta: apis.ObjectMeta{Name: "pv", ResourceVersion: "1"},
			Spec: v1.PersistentVolumeSpec{
				Capacity:               v1.ResourceList{v1.ResourceStorage: resource.MustParse("1Gi")},
				AccessModes:            []v1.PersistentVolumeAccessMode{v1.ReadWriteOnce},
				StorageClassName:       "static",
				PersistentVolumeSource: v1.PersistentVolumeSource{NFS: &v1.NFSVolumeSource{Server: "nfs", Path: "/pv"}},
			},
			Status: v1.PersistentVolumeStatus{Phase: v1.VolumeAvailable},
		},
	}
	for _, class := range []string{"static", "dynamic"} {
		objects = append(objects, &v1.PersistentVolumeClaim{
			ObjectMeta: apis.ObjectMeta{Name: "pvc-" + class, Namespace: namespace, UID: types.UID("uid-pvc-" + class), ResourceVersion: "1"},
			Spec: v1.PersistentVolumeClaimSpec{
				AccessModes:      []v1.PersistentVolumeAccessMode{v1.ReadWriteOnce},
				Resources:        v1.VolumeResourceRequirements{Requests: v1.ResourceList{v1.ResourceStorage: resource.MustParse("1Gi")}},
				StorageClassName: new(class),
			},
		})
	}
	clientSet := fake.NewClientset(objects...)
	factory := informers.NewSharedInformerFactory(clientSet, 0)
	// the bind returns right after the API calls instead of waiting for a PV controller
	binder, err := volumebinding.NewVolumeBinder(klog.NewKlogr(), clientSet, schedfeature.Features{},
		factory.Core().V1().Pods(), factory.Core().V1().Nodes(), factory.Storage().V1().CSINodes(),
		factory.Core().V1().PersistentVolumeClaims(), factory.Core().V1().PersistentVolumes(), factory.Storage().V1().StorageClasses(),
		volumebinding.CapacityCheck{CSIDriverInformer: factory.Storage().V1().CSIDrivers(), CSIStorageCapacityInformer: factory.Storage().V1().CSIStorageCapacities()},
		time.Millisecond)
	assert.NilError(t, err)
	factory.Start(t.Context().Done())
	for informer, synced := range factory.WaitForCacheSync(t.Context().Done()) {
		assert.Assert(t, synced, "informer %v not synced", informer)
	}
	t.Cleanup(factory.Shutdown)

	context := initContextForTest()
	setVolumeBinder(context, binder)
	context.schedulerCache.UpdateNode(&v1.Node{ObjectMeta: apis.ObjectMeta{Name: fakeNodeName}})
	for _, pod := range pods {
		context.schedulerCache.UpdatePod(pod)
	}
	return context, clientSet
}

// TestBindPodVolumesAssumesAgain verifies that the bind writes the binding of a claim whose
// assumption a failed BindPodVolumes call or the revert of another pod removed.
func TestBindPodVolumesAssumesAgain(t *testing.T) {
	failFirstUpdate := func(resource string) func(t *testing.T, ctx *Context, clientSet *fake.Clientset, pod *v1.Pod) {
		return func(t *testing.T, ctx *Context, clientSet *fake.Clientset, pod *v1.Pod) {
			failed := false
			clientSet.PrependReactor("update", resource, func(k8stesting.Action) (bool, runtime.Object, error) {
				if failed {
					return false, nil, nil
				}
				failed = true
				return true, nil, fmt.Errorf("update failed")
			})
			assert.ErrorContains(t, ctx.bindPodVolumes(pod), "update failed")
		}
	}
	// pod2 shares the claim, and its revert removes the assumption pod1 relies on
	revertOtherPod := func(t *testing.T, ctx *Context, _ *fake.Clientset, _ *v1.Pod) {
		assert.NilError(t, ctx.AssumePod(pod2UID, fakeNodeName))
		ctx.revertPodVolumeAssumptions(pod2UID)
	}
	tests := []struct {
		name  string
		claim string
		drop  func(t *testing.T, ctx *Context, clientSet *fake.Clientset, pod *v1.Pod)
	}{
		{name: "static PV after an API error", claim: "pvc-static", drop: failFirstUpdate("persistentvolumes")},
		{name: "dynamic claim after an API error", claim: "pvc-dynamic", drop: failFirstUpdate("persistentvolumeclaims")},
		{name: "static PV after the revert of a pod with the same claim", claim: "pvc-static", drop: revertOtherPod},
		{name: "dynamic claim after the revert of a pod with the same claim", claim: "pvc-dynamic", drop: revertOtherPod},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			volume := v1.Volume{Name: "data", VolumeSource: v1.VolumeSource{
				PersistentVolumeClaim: &v1.PersistentVolumeClaimVolumeSource{ClaimName: tt.claim}}}
			pod1 := newPodHelper(podName1, namespace, pod1UID, "", appID, v1.PodPending)
			pod1.Spec.Volumes = []v1.Volume{volume}
			pod2 := newPodHelper(podName2, namespace, pod2UID, "", appID, v1.PodPending)
			pod2.Spec.Volumes = []v1.Volume{volume}
			context, clientSet := initVolumeBindTest(t, pod1, pod2)
			assert.NilError(t, context.AssumePod(pod1UID, fakeNodeName))

			tt.drop(t, context, clientSet, pod1)
			assert.ErrorContains(t, context.bindPodVolumes(pod1), "context deadline exceeded", "only the wait for the PV controller should fail")
			if tt.claim == "pvc-static" {
				pv, err := clientSet.CoreV1().PersistentVolumes().Get(t.Context(), "pv", apis.GetOptions{})
				assert.NilError(t, err)
				assert.Assert(t, pv.Spec.ClaimRef != nil && pv.Spec.ClaimRef.Name == tt.claim, "PV not bound to the claim")
			} else {
				pvc, err := clientSet.CoreV1().PersistentVolumeClaims(namespace).Get(t.Context(), tt.claim, apis.GetOptions{})
				assert.NilError(t, err)
				assert.Equal(t, pvc.Annotations[storagehelpers.AnnSelectedNode], fakeNodeName, "claim not given the node to provision on")
			}
		})
	}
}

func TestDRAPluginCallsDoNotBlockOtherPods(t *testing.T) {
	tests := []struct {
		name string
		call func(ctx *Context, pod *v1.Pod, cycleState *framework.CycleState)
	}{
		{name: "reserve", call: func(ctx *Context, pod *v1.Pod, _ *framework.CycleState) { ctx.reserve(string(pod.UID), fakeNodeName) }},
		{name: "prebind", call: func(ctx *Context, pod *v1.Pod, _ *framework.CycleState) { ctx.preBind(string(pod.UID), fakeNodeName) }},
		{name: "unreserve", call: func(ctx *Context, pod *v1.Pod, cycleState *framework.CycleState) {
			ctx.unreserve(pod, cycleState, fakeNodeName)
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			apiProvider := client.NewMockedAPIProvider(false)
			schedulerCache := external.NewSchedulerCache(apiProvider.GetAPIs())
			schedulerCache.UpdateNode(nodeForTest(fakeNodeName, "10G", "10"))
			pod := newDRATestPod("dra-pod", "dra-uid")
			other := newDRATestPod("other-pod", "other-uid")
			schedulerCache.UpdatePod(pod)
			schedulerCache.UpdatePod(other)
			cycleState := framework.NewCycleState()
			schedulerCache.StoreCycleState(pod, cycleState)
			pm := NewMockPredicateManager(false, false, false, false, false)
			ctx, _ := initContextWithMockedPredicateManager(apiProvider, pm, schedulerCache)
			ctx.Stop()

			inPlugin, release := make(chan struct{}), make(chan struct{})
			var wrongArgs atomic.Bool
			block := func(p *v1.Pod, cs *framework.CycleState, nodeName string) {
				if p.UID != pod.UID || cs != cycleState || nodeName != fakeNodeName {
					wrongArgs.Store(true)
				}
				close(inPlugin)
				<-release
			}
			pm.reserveFn, pm.preBindFn, pm.unreserveFn = block, block, block
			called := make(chan struct{})
			go func() {
				tt.call(ctx, pod, cycleState)
				close(called)
			}()
			select {
			case <-inPlugin:
			case <-called:
				t.Fatal("the plugin was not called")
			}

			// UpdatePod needs the context write lock, PreFilter the cache write lock
			done := make(chan struct{})
			go func() {
				ctx.UpdatePod(other, other.DeepCopy())
				ctx.PreFilter(string(other.UID), false)
				close(done)
			}()
			select {
			case <-done:
			case <-time.After(time.Second):
				t.Error("UpdatePod and PreFilter of another pod waited for the plugin call")
			}
			close(release)
			<-called
			<-done
			assert.Assert(t, schedulerCache.GetCycleState(other) != nil, "PreFilter of the other pod should store its cycle state")
			assert.Assert(t, !wrongArgs.Load(), "the plugin should get the pod, cycle state and node")
		})
	}
}

func waitForNodeAcceptedEvent(recorder *k8sEvents.FakeRecorder) error {
	// fetch the "node accepted" event
	err := utils.WaitForCondition(func() bool {
		for {
			select {
			case event := <-recorder.Events:
				log.Log(log.Test).Info(event)
				if strings.Contains(event, "accepted by the scheduler") {
					return true
				}
			default:
				return false
			}
		}
	}, 10*time.Millisecond, time.Second)
	return err
}

func nodeForTest(nodeID, memory, cpu string) *v1.Node {
	resourceList := make(map[v1.ResourceName]resource.Quantity)
	resourceList[v1.ResourceName("memory")] = resource.MustParse(memory)
	resourceList[v1.ResourceName("cpu")] = resource.MustParse(cpu)
	return &v1.Node{
		TypeMeta: apis.TypeMeta{
			Kind:       "Node",
			APIVersion: "v1",
		},
		ObjectMeta: apis.ObjectMeta{
			Name:      nodeID,
			Namespace: Default,
			UID:       uid1,
		},
		Spec: v1.NodeSpec{},
		Status: v1.NodeStatus{
			Allocatable: resourceList,
		},
	}
}

func foreignPod(podName, memory, cpu string) *v1.Pod {
	containers := make([]v1.Container, 0)
	c1Resources := make(map[v1.ResourceName]resource.Quantity)
	c1Resources[v1.ResourceMemory] = resource.MustParse(memory)
	c1Resources[v1.ResourceCPU] = resource.MustParse(cpu)
	containers = append(containers, v1.Container{
		Name: "container-01",
		Resources: v1.ResourceRequirements{
			Requests: c1Resources,
		},
	})

	return &v1.Pod{
		TypeMeta: apis.TypeMeta{
			Kind:       kindPod,
			APIVersion: "v1",
		},
		ObjectMeta: apis.ObjectMeta{
			Name:      podName,
			UID:       types.UID(podName),
			Namespace: "testNamespace",
		},
		Spec: v1.PodSpec{
			Containers: containers,
		},
	}
}

func TestRegisterPods(t *testing.T) {
	context := initContextForTest()

	pods, err := context.registerPods()
	assert.NilError(t, err, "register pods with empty setup should not fail")
	assert.Equal(t, len(pods), 0, "should have returned an empty pod list")

	var api *client.MockedAPIProvider
	switch v := context.apiProvider.(type) {
	case *client.MockedAPIProvider:
		api = v
	default:
		t.Fatalf("api type not recognized")
	}
	pod1 := newPodHelper(appID1, namespace, uid1, nodeName1, appID1, v1.PodRunning)
	pod2 := newPodHelper(appID2, namespace, uid2, nodeName1, appID2, v1.PodRunning)
	pod3 := newPodHelper(appID3, namespace, uid3, nodeName1, appID3, v1.PodSucceeded)
	pod4 := newPodHelper(appID4, namespace, uid4, nodeName1, appID4, v1.PodRunning)

	// add pods in arbitrary order to test deterministic sorting by UID when creation timestamps are identical
	api.GetPodListerMock().AddPod(pod4)
	api.GetPodListerMock().AddPod(pod1)
	api.GetPodListerMock().AddPod(pod3)
	api.GetPodListerMock().AddPod(pod2)

	pods, err = context.registerPods()
	assert.NilError(t, err, "register pods should not have failed")
	assert.Assert(t, assertListerPods(pods, 3), "should have returned 3 running pods in the list")
	assert.Equal(t, string(pods[0].UID), uid1, "pods with identical creation time should be sorted deterministically by UID: expected pod1 at index 0")
	assert.Equal(t, string(pods[1].UID), uid2, "pods with identical creation time should be sorted deterministically by UID: expected pod2 at index 1")
	assert.Assert(t, pods[2] == nil, "terminated pod3 should be nil")
	assert.Equal(t, string(pods[3].UID), uid4, "pods with identical creation time should be sorted deterministically by UID: expected pod4 at index 3")

	assert.Assert(t, context.schedulerCache.GetPod(string(pod1.UID)) != nil, "expected to find pod 1 in cache")
	assert.Assert(t, context.schedulerCache.GetPod(string(pod2.UID)) != nil, "expected to find pod 2 in cache")
	assert.Assert(t, context.schedulerCache.GetPod(string(pod3.UID)) == nil, "not expected to find pod 3 in cache")
	assert.Assert(t, context.schedulerCache.GetPod(string(pod4.UID)) != nil, "expected to find pod 4 in cache")

	// prep for finalising the pods
	// new pod added (should be ignored)
	pod5 := newPodHelper(appID5, namespace, uid5, nodeName1, appID5, v1.PodRunning)
	api.GetPodListerMock().AddPod(pod5)
	// update pod 1 is now marked as terminated (will be removed)
	pod1.Status = v1.PodStatus{
		Phase: v1.PodSucceeded,
	}
	api.GetPodListerMock().AddPod(pod1)
	// remove pod 4 as if it was removed from K8s (will be removed)
	api.GetPodListerMock().DeletePod(pod4)

	err = context.finalizePods(pods)
	assert.NilError(t, err, "finalize pods should not have failed")
	assert.Assert(t, context.schedulerCache.GetPod(string(pod1.UID)) == nil, "not expected to find pod 1 in cache")
	assert.Assert(t, context.schedulerCache.GetPod(string(pod2.UID)) != nil, "expected to find pod 2 in cache")
	assert.Assert(t, context.schedulerCache.GetPod(string(pod3.UID)) == nil, "not expected to find pod 3 in cache")
	assert.Assert(t, context.schedulerCache.GetPod(string(pod4.UID)) == nil, "not expected to find pod 4 in cache")
	assert.Assert(t, context.schedulerCache.GetPod(string(pod5.UID)) == nil, "not expected to find pod 5 in cache")
}

func assertListerPods(pods []*v1.Pod, count int) bool {
	counted := 0
	for _, pod := range pods {
		if pod != nil {
			counted++
		}
	}
	return count == counted
}

func TestTerminatedOrphanedForeignPodNotAdopted(t *testing.T) {
	testCases := []struct {
		name          string
		terminalPhase v1.PodPhase
	}{
		{"Succeeded", v1.PodSucceeded},
		{"Failed", v1.PodFailed},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			context, apiProvider := initContextAndAPIProviderForTest()
			dispatcher.Start()
			defer dispatcher.UnregisterAllEventHandlers()
			defer dispatcher.Stop()

			apiProvider.MockSchedulerAPIUpdateNodeFn(func(request *si.NodeRequest) error {
				for _, node := range request.Nodes {
					dispatcher.Dispatch(CachedSchedulerNodeEvent{
						NodeID: node.NodeID,
						Event:  NodeAccepted,
					})
				}
				return nil
			})

			// 1. Add two foreign pods assigned to Host1 before Host1 is added:
			//    - pod 1: will terminate while orphaned
			//    - pod 2: remains running (live control)
			deadPod := newPodHelper("dead-foreign-pod", Default, uid1, Host1, "", v1.PodRunning)
			deadPod.Spec.SchedulerName = "default-scheduler"
			context.AddPod(deadPod)

			livePod := newPodHelper("live-foreign-pod", Default, uid2, Host1, "", v1.PodRunning)
			livePod.Spec.SchedulerName = "default-scheduler"
			context.AddPod(livePod)

			assert.Assert(t, context.schedulerCache.IsPodOrphaned(uid1), "deadPod should be marked as orphaned")
			assert.Assert(t, context.schedulerCache.IsPodOrphaned(uid2), "livePod should be marked as orphaned")
			assert.Assert(t, context.schedulerCache.GetPod(uid1) != nil, "deadPod should be in cache")
			assert.Assert(t, context.schedulerCache.GetPod(uid2) != nil, "livePod should be in cache")
			assert.Equal(t, apiProvider.GetSchedulerAPIUpdateAllocationCount(), int32(0))

			// 2. deadPod terminates while still orphaned
			deadPodTerminated := deadPod.DeepCopy()
			deadPodTerminated.Status.Phase = tc.terminalPhase
			context.UpdatePod(deadPod, deadPodTerminated)

			// Invariant: Terminated orphaned pod must be purged; live orphaned pod must remain
			assert.Assert(t, context.schedulerCache.GetPod(uid1) == nil, "terminated orphaned pod must be removed from cache")
			assert.Assert(t, !context.schedulerCache.IsPodOrphaned(uid1), "terminated orphaned pod must not remain in orphan map")
			assert.Assert(t, context.schedulerCache.GetPod(uid2) != nil, "live orphaned pod must remain in cache")
			assert.Assert(t, context.schedulerCache.IsPodOrphaned(uid2), "live orphaned pod must remain in orphan map")
			assert.Equal(t, apiProvider.GetSchedulerAPIUpdateAllocationCount(), int32(0),
				"orphaned pod termination must not send release request to core")

			// 3. Node Host1 is now registered
			node := v1.Node{
				ObjectMeta: apis.ObjectMeta{
					Name:      Host1,
					Namespace: Default,
					UID:       uid1,
				},
				Status: v1.NodeStatus{
					Allocatable: map[v1.ResourceName]resource.Quantity{
						v1.ResourceCPU:    resource.MustParse("2"),
						v1.ResourceMemory: resource.MustParse("2048Mi"),
					},
				},
			}
			context.addNode(&node)

			// Invariant: Core must receive EXACTLY 1 allocation (for the live pod), not the dead pod
			assert.Equal(t, apiProvider.GetSchedulerAPIUpdateAllocationCount(), int32(1),
				"only the live orphaned pod must be adopted on node registration")

			// Invariant: The shim NodeInfo predicate cache must ONLY contain the live pod
			nodeInfo := context.schedulerCache.GetNode(Host1)
			assert.Assert(t, nodeInfo != nil, "node must exist in scheduler cache")
			pods := nodeInfo.GetPods()
			assert.Equal(t, len(pods), 1, "nodeInfo should only contain the live adopted pod")
			assert.Equal(t, pods[0].GetPod().UID, types.UID(uid2), "nodeInfo pod must match livePod UID")
		})
	}
}

func TestContextStop(t *testing.T) {
	context := NewContext(client.NewMockedAPIProvider(false))
	assert.Assert(t, context.resourceSliceTracker != nil)
	assert.Equal(t, context.GetSchedulerCache(), context.schedulerCache)

	context.Stop()
	assert.Assert(t, context.resourceSliceTracker == nil)
}

func TestNewContextDisablesDRADeviceBindingConditions(t *testing.T) {
	tests := map[string]struct {
		bindingConditions []string
		filterErr         string
	}{
		"device without binding conditions": {},
		"device with binding conditions":    {bindingConditions: []string{"attached"}, filterErr: "cannot allocate all claims"},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			// turn the feature back on so that the result depends on this NewContext
			assert.NilError(t, predicates.SetFeatureGate(feature.DefaultMutableFeatureGate, features.DRADeviceBindingConditions, true),
				"failed to turn the feature back on")
			context := newDRAContextForTest(t, tc.bindingConditions)
			node := nodeForTest(Host1, "10G", "10")
			node.Status.Allocatable[v1.ResourcePods] = resource.MustParse("10")
			context.schedulerCache.UpdateNode(node)
			pod := newDRATestPod("dra-pod", uid1)
			pod.Namespace = "default"
			pod.Spec.ResourceClaims[0].ResourceClaimName = new("claim")
			context.schedulerCache.UpdatePod(pod)
			var resp *si.PreFilterPredicatesResponse
			err := utils.WaitForCondition(func() bool {
				if !context.resourceSliceTracker.HasSynced() {
					return false
				}
				resp = context.PreFilter(uid1, true)
				return resp.Success
			}, 10*time.Millisecond, time.Second)
			assert.NilError(t, err, "slices not synced or PreFilter failed: %v", resp)
			err = context.IsPodFitNode(uid1, Host1, true)
			if tc.filterErr == "" {
				assert.NilError(t, err, "the device should be allocated")
			} else {
				assert.ErrorContains(t, err, tc.filterErr, "the device should be skipped")
			}
		})
	}
}

// newDRAContextForTest returns a context whose DRA plugin sees one device on Host1 and the claims, one named "claim" if none are given.
func newDRAContextForTest(t *testing.T, bindingConditions []string, claims ...string) *Context {
	device := apiresourcev1.Device{Name: "gpu-0", BindingConditions: bindingConditions}
	if len(bindingConditions) > 0 {
		device.BindingFailureConditions = []string{"failed"}
	}
	if len(claims) == 0 {
		claims = []string{"claim"}
	}
	objects := []runtime.Object{
		&apiresourcev1.DeviceClass{
			ObjectMeta: apis.ObjectMeta{Name: "gpu"},
			Spec: apiresourcev1.DeviceClassSpec{Selectors: []apiresourcev1.DeviceSelector{{
				CEL: &apiresourcev1.CELDeviceSelector{Expression: `device.driver == "gpu.example.com"`},
			}}},
		},
		&apiresourcev1.ResourceSlice{
			ObjectMeta: apis.ObjectMeta{Name: "gpu-slice"},
			Spec: apiresourcev1.ResourceSliceSpec{
				Driver:   "gpu.example.com",
				Pool:     apiresourcev1.ResourcePool{Name: Host1, ResourceSliceCount: 1},
				NodeName: new(Host1),
				Devices:  []apiresourcev1.Device{device},
			},
		},
	}
	for _, name := range claims {
		objects = append(objects, &apiresourcev1.ResourceClaim{
			ObjectMeta: apis.ObjectMeta{Name: name, Namespace: "default", UID: types.UID("uid-" + name)},
			Spec: apiresourcev1.ResourceClaimSpec{Devices: apiresourcev1.DeviceClaim{Requests: []apiresourcev1.DeviceRequest{{
				Name: "gpu",
				Exactly: &apiresourcev1.ExactDeviceRequest{
					DeviceClassName: "gpu",
					AllocationMode:  apiresourcev1.DeviceAllocationModeExactCount,
					Count:           1,
				},
			}}}},
		})
	}
	informerFactory := informers.NewSharedInformerFactory(fake.NewClientset(objects...), 0)
	apiProvider := client.NewMockedAPIProvider(false)
	clients := apiProvider.GetAPIs()
	clients.InformerFactory = informerFactory
	clients.ResourceClaimsInformer = informerFactory.Resource().V1().ResourceClaims()
	clients.ResourceSlicesInformer = informerFactory.Resource().V1().ResourceSlices()
	clients.DeviceTaintsInformer = informerFactory.Resource().V1().DeviceTaintRules()
	context := NewContext(apiProvider)
	informerFactory.Start(t.Context().Done())
	t.Cleanup(func() {
		context.Stop()
		informerFactory.Shutdown()
	})
	return context
}

func TestOriginatorWithInvalidPlaceholderFlag(t *testing.T) {
	for _, group := range []string{"", "test-group-1"} {
		t.Run("task group="+group, func(t *testing.T) {
			context := initContextForTest()
			pod := &v1.Pod{ObjectMeta: apis.ObjectMeta{
				Name: "originator", Namespace: "default", UID: uid1,
				Labels: map[string]string{"applicationId": "app-originator", "queue": queueNameA},
				Annotations: map[string]string{
					constants.AnnotationPlaceholderFlag: "true",
					constants.AnnotationTaskGroupName:   group,
					constants.AnnotationTaskGroups:      taskGroupInfo,
				},
				OwnerReferences: []apis.OwnerReference{{Kind: "Job", Name: "job", UID: "job-uid"}},
			}, Spec: v1.PodSpec{SchedulerName: "yunikorn"}}
			context.AddPod(pod)
			app := context.getApplication("app-originator")
			assert.Assert(t, app != nil)
			originator := app.GetOriginatingTask()
			assert.Assert(t, originator != nil)
			assert.Equal(t, originator.taskID, string(uid1))
			assert.Equal(t, originator.IsPlaceholder(), false)
			holder := newPlaceholder("placeholder", app, app.taskGroups[0])
			assert.DeepEqual(t, holder.pod.OwnerReferences, getOwnerReference(pod))
			assert.Equal(t, utils.GetPlaceholderFlagFromPodSpec(holder.pod), true)
			allocation := getExistingAllocation(pod)
			assert.Assert(t, allocation != nil)
			assert.Equal(t, allocation.Placeholder, false)
			allocation = getExistingAllocation(holder.pod)
			assert.Assert(t, allocation != nil)
			assert.Equal(t, allocation.Placeholder, true)
		})
	}
}
