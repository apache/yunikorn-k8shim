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

package client

import (
	"testing"

	"gotest.tools/v3/assert"
	"k8s.io/kubernetes/pkg/features"
)

func TestInformerTypes(t *testing.T) {
	assert.Equal(t, 21, len(informerTypes), "wrong informerTypes length")

	assert.Equal(t, "Pod", PodInformerHandlers.String())
	assert.Equal(t, "Node", NodeInformerHandlers.String())
	assert.Equal(t, "ConfigMap", ConfigMapInformerHandlers.String())
	assert.Equal(t, "PV", PVInformerHandlers.String())
	assert.Equal(t, "PVC", PVCInformerHandlers.String())
	assert.Equal(t, "Storage", StorageInformerHandlers.String())
	assert.Equal(t, "CSINode", CSINodeInformerHandlers.String())
	assert.Equal(t, "CSIDriver", CSIDriverInformerHandlers.String())
	assert.Equal(t, "CSIStorageCapacity", CSIStorageCapacityInformerHandlers.String())
	assert.Equal(t, "Namespace", NamespaceInformerHandlers.String())
	assert.Equal(t, "PriorityClass", PriorityClassInformerHandlers.String())
	assert.Equal(t, "Service", ServiceInformerHandlers.String())
	assert.Equal(t, "ReplicationController", ReplicationControllerInformerHandlers.String())
	assert.Equal(t, "ReplicaSet", ReplicaSetInformerHandlers.String())
	assert.Equal(t, "StatefulSet", StatefulSetInformerHandlers.String())
	assert.Equal(t, "VolumeAttachment", VolumeAttachmentInformerHandlers.String())
	assert.Equal(t, "ResourceClaims", ResourceClaimsInformerHandlers.String())
	assert.Equal(t, "ResourceClaimTemplates", ResourceClaimTemplatesInformerHandlers.String())
	assert.Equal(t, "ResourceSlices", ResourceSlicesInformerHandlers.String())
	assert.Equal(t, "DeviceTaints", DeviceTaintsInformerHandlers.String())
	assert.Equal(t, "DeviceClasses", DeviceClassesInformerHandlers.String())
}

func TestMockedAPIProvider_GetPodBindStats(t *testing.T) {
	mock := &MockedAPIProvider{
		clients: &Clients{
			KubeClient: &KubeClientMock{
				bindStats: BindStats{
					Success: 10,
					Errors:  2,
				},
			},
		},
	}

	got := mock.GetPodBindStats()
	assert.DeepEqual(t, &BindStats{
		Success: 10,
		Errors:  2,
	}, got)

	nilMock := &MockedAPIProvider{
		clients: &Clients{
			KubeClient: nil,
		},
	}

	got = nilMock.GetPodBindStats()
	assert.DeepEqual(t, (*BindStats)(nil), got)
}

func TestMockedAPIProvider_GetBoundPods(t *testing.T) {
	mock := &MockedAPIProvider{
		clients: &Clients{
			KubeClient: &KubeClientMock{
				boundPods: []BoundPod{
					{Pod: "pod1", Host: "h1"},
					{Pod: "pod2", Host: "h2"},
				},
			},
		},
	}
	got := mock.GetBoundPods(true)
	assert.DeepEqual(t, []BoundPod{
		{Pod: "pod1", Host: "h1"},
		{Pod: "pod2", Host: "h2"},
	}, got)

	emptyMock := &MockedAPIProvider{
		clients: &Clients{
			KubeClient: &KubeClientMock{
				boundPods: []BoundPod{},
			},
		},
	}
	got = emptyMock.GetBoundPods(true)
	assert.DeepEqual(t, []BoundPod{}, got)
}

func TestMockedAPIProvider_SetServerVersion(t *testing.T) {
	assert.Assert(t, NewMockedAPIProvider(false).GetAPIs().IsFeatureEnabled(features.DynamicResourceAllocation), "test mode enables every feature")

	// one provider per version, so that no check can see a version read earlier
	provider := NewMockedAPIProvider(false)
	provider.SetServerVersion("1", "33")
	assert.Assert(t, !provider.GetAPIs().IsFeatureEnabled(features.DynamicResourceAllocation))

	provider = NewMockedAPIProvider(false)
	provider.SetServerVersion("1", "34")
	assert.Assert(t, provider.GetAPIs().IsFeatureEnabled(features.DynamicResourceAllocation))
}
