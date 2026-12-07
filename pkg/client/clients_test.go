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
	"time"

	"gotest.tools/v3/assert"
	"k8s.io/apimachinery/pkg/util/version"
	apimachineryversion "k8s.io/apimachinery/pkg/version"
	fakediscovery "k8s.io/client-go/discovery/fake"
	"k8s.io/component-base/featuregate"
	"k8s.io/kubernetes/pkg/features"

	"github.com/apache/yunikorn-k8shim/pkg/common/test"
	"github.com/apache/yunikorn-k8shim/pkg/common/utils"
)

const (
	noOfInformers = 21 // total number of active informers
)

func TestWaitForSync(t *testing.T) {
	clients := getClients()
	test.SyncDone.Store(false)
	go func() {
		time.Sleep(500 * time.Millisecond)
		test.SyncDone.Store(true)
	}()

	start := time.Now()
	clients.WaitForSync()
	diff := time.Since(start)
	assert.Equal(t, int64(1000), diff.Truncate(time.Second).Milliseconds(), "WaitForSync() didn't block for 1 second")
}

func TestRun(t *testing.T) {
	stopped := false
	clients := getClients()
	test.RunningInformers.Store(0)
	stop := make(chan struct{})
	defer func() {
		if !stopped {
			close(stop)
		}
	}()

	clients.Run(stop)
	err := utils.WaitForCondition(func() bool {
		return test.RunningInformers.Load() == noOfInformers
	}, 10*time.Millisecond, time.Second)
	assert.NilError(t, err, "number of running informers: expected %d got %d", noOfInformers, test.RunningInformers.Load())

	close(stop)
	stopped = true
	err = utils.WaitForCondition(func() bool {
		return test.RunningInformers.Load() == 0
	}, 10*time.Millisecond, time.Second)
	assert.NilError(t, err, "no. of informers still running: %d", test.RunningInformers.Load())
}

func TestIsFeatureEnabled(t *testing.T) {
	tests := []struct {
		name     string
		minor    string
		expected bool
	}{
		{"disabled in beta", "36", false},
		{"enabled in GA", "37", true},
		{"enabled after GA", "38", true},
		{"invalid server version", "", false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			kubeClient := NewKubeClientMock(false)
			fakeDiscovery, ok := kubeClient.GetClientSet().Discovery().(*fakediscovery.FakeDiscovery)
			assert.Assert(t, ok, "expected the fake discovery client")
			fakeDiscovery.FakedServerVersion = &apimachineryversion.Info{Major: "1", Minor: tc.minor}
			clients := &Clients{KubeClient: kubeClient}
			assert.Equal(t, tc.expected, clients.IsFeatureEnabled(features.DRADeviceTaintRules))
		})
	}
	assert.Assert(t, getClients().IsFeatureEnabled(features.DRADeviceTaintRules), "all features should be enabled in test mode")
}

func TestIsEnabledAtVersion(t *testing.T) {
	promoted := featuregate.VersionedSpecs{
		{Version: version.MustParse("1.30"), Default: false, PreRelease: featuregate.Alpha},
		{Version: version.MustParse("1.32"), Default: true, PreRelease: featuregate.Beta},
		{Version: version.MustParse("1.34"), Default: true, PreRelease: featuregate.GA},
	}
	deprecated := featuregate.VersionedSpecs{
		{Version: version.MustParse("1.0"), Default: true, PreRelease: featuregate.GA},
		{Version: version.MustParse("1.33"), Default: false, PreRelease: featuregate.Deprecated},
		{Version: version.MustParse("1.36"), Default: false, PreRelease: featuregate.Deprecated, LockToDefault: true},
	}
	compatibility := featuregate.VersionedSpecs{
		{Version: version.MustParse("1.35"), Default: false, PreRelease: featuregate.Beta},
		{Version: version.MustParse("1.35"), Default: true, PreRelease: featuregate.Beta, MinCompatibilityVersion: version.MustParse("1.35")},
	}
	tests := []struct {
		name     string
		specs    featuregate.VersionedSpecs
		version  string
		expected bool
	}{
		{"before the first spec", promoted, "1.29", false},
		{"disabled in alpha", promoted, "1.30", false},
		{"between specs", promoted, "1.33", true},
		{"enabled in GA", promoted, "1.34", true},
		{"newer than the latest spec", promoted, "1.38", true},
		{"enabled before deprecation", deprecated, "1.32", true},
		{"locked to disabled", deprecated, "1.37", false},
		{"min compatibility version not met", compatibility, "1.35", false},
		{"min compatibility version met", compatibility, "1.36", true},
		{"unknown feature", nil, "1.37", false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.expected, isEnabledAtVersion(tc.specs, version.MustParse(tc.version)))
		})
	}
}

func getClients() *Clients {
	return &Clients{
		KubeClient:                     NewKubeClientMock(true),
		ConfigMapInformer:              test.NewMockedConfigMapInformer(),
		CSIDriverInformer:              NewMockedCSIDriverInformer(),
		CSINodeInformer:                NewMockedCSINodeInformer(),
		CSIStorageCapacityInformer:     NewMockedCSIStorageCapacityInformer(),
		NamespaceInformer:              test.NewMockNamespaceInformer(false),
		NodeInformer:                   test.NewMockedNodeInformer(),
		PodInformer:                    test.NewMockedPodInformer(),
		PriorityClassInformer:          test.NewMockPriorityClassInformer(),
		PVCInformer:                    NewMockedPersistentVolumeClaimInformer(),
		PVInformer:                     NewMockedPersistentVolumeInformer(),
		ReplicaSetInformer:             NewMockedReplicaSetInformer(),
		ReplicationControllerInformer:  NewMockedReplicationControllerInformer(),
		ServiceInformer:                NewMockedServiceInformer(),
		StatefulSetInformer:            NewMockedStatefulSetInformer(),
		StorageClassInformer:           NewMockedStorageClassInformer(),
		VolumeAttachmentInformer:       test.NewMockVolumeAttachmentInformer(),
		ResourceClaimsInformer:         NewMockedResourceClaimsInformer(),
		ResourceClaimTemplatesInformer: NewMockedResourceClaimTemplatesInformer(),
		ResourceSlicesInformer:         NewMockedResourceSlicesInformer(),
		DeviceTaintsInformer:           NewMockedDeviceTaintsInformer(),
		DeviceClassesInformer:          NewMockedDeviceClassesInformer(),
		testMode:                       true,
	}
}
