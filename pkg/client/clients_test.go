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
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"

	"gotest.tools/v3/assert"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	k8sversion "k8s.io/apimachinery/pkg/version"
	fakediscovery "k8s.io/client-go/discovery/fake"
	"k8s.io/client-go/kubernetes/fake"
	cgotesting "k8s.io/client-go/testing"
	"k8s.io/kubernetes/pkg/features"

	"github.com/apache/yunikorn-k8shim/pkg/common/test"
	"github.com/apache/yunikorn-k8shim/pkg/common/utils"
	"github.com/apache/yunikorn-k8shim/pkg/conf"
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

// TestServerVersionReadOnce verifies that a later failing read does not change which features are enabled.
func TestServerVersionReadOnce(t *testing.T) {
	clients, clientSet := newClientsForServer(t, "37")
	assert.Assert(t, clients.IsFeatureEnabled(features.DynamicResourceAllocation))
	clientSet.PrependReactor("get", "version", func(cgotesting.Action) (bool, runtime.Object, error) {
		return true, nil, errors.New("unavailable")
	})
	assert.Assert(t, clients.IsFeatureEnabled(features.DynamicResourceAllocation))
}

// TestDRAWithoutResourceV1 verifies that DRA stays off when the server does not serve resource.k8s.io/v1.
func TestDRAWithoutResourceV1(t *testing.T) {
	clients, clientSet := newClientsForServer(t, "34")
	clientSet.Resources = nil
	assert.Assert(t, !clients.IsFeatureEnabled(features.DynamicResourceAllocation))
	// the first answer is kept
	clientSet.Resources = []*metav1.APIResourceList{{GroupVersion: "resource.k8s.io/v1"}}
	assert.Assert(t, !clients.IsFeatureEnabled(features.DynamicResourceAllocation))

	clients, clientSet = newClientsForServer(t, "34")
	clientSet.PrependReactor("get", "resource", func(cgotesting.Action) (bool, runtime.Object, error) {
		return true, nil, errors.New("unavailable")
	})
	// only not found turns DRA off
	assert.Assert(t, clients.IsFeatureEnabled(features.DynamicResourceAllocation))
	// and that answer is kept
	clientSet.ReactionChain = clientSet.ReactionChain[1:]
	clientSet.Resources = nil
	assert.Assert(t, clients.IsFeatureEnabled(features.DynamicResourceAllocation))
}

// newClientsForServer returns clients for a fake API server of the given minor version.
func newClientsForServer(t *testing.T, minor string) (*Clients, *fake.Clientset) {
	t.Helper()
	kubeClient := NewKubeClientMock(false)
	clientSet, ok := kubeClient.GetClientSet().(*fake.Clientset)
	assert.Assert(t, ok)
	discovery, ok := clientSet.Discovery().(*fakediscovery.FakeDiscovery)
	assert.Assert(t, ok)
	discovery.FakedServerVersion = &k8sversion.Info{Major: "1", Minor: minor}
	return &Clients{KubeClient: kubeClient}, clientSet
}

func TestNewAPIFactoryWithoutServerVersion(t *testing.T) {
	_, err := newAPIFactoryFor(t, "http://127.0.0.1:1")
	assert.ErrorContains(t, err, "failed to read the server version")
}

// TestNewAPIFactoryReadsServerVersion verifies that the version is read before the factory is returned.
func TestNewAPIFactoryReadsServerVersion(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprint(w, `{"major":"1","minor":"37"}`)
	}))
	defer server.Close()

	factory, err := newAPIFactoryFor(t, server.URL)
	assert.NilError(t, err)
	parsed := factory.GetAPIs().serverVersion.Load()
	assert.Assert(t, parsed != nil && parsed.String() == "1.37")
}

// newAPIFactoryFor returns a factory for the API server at serverURL.
func newAPIFactoryFor(t *testing.T, serverURL string) (*APIFactory, error) {
	t.Helper()
	kubeconfig := filepath.Join(t.TempDir(), "kubeconfig")
	assert.NilError(t, os.WriteFile(kubeconfig, fmt.Appendf(nil, `apiVersion: v1
kind: Config
clusters: [{name: c, cluster: {server: %q}}]
contexts: [{name: c, context: {cluster: c, user: u}}]
current-context: c
users: [{name: u, user: {}}]
`, serverURL), 0o600))
	// inside a pod the in-cluster config would win over the kubeconfig
	t.Setenv("KUBERNETES_SERVICE_HOST", "")
	return NewAPIFactory(nil, &conf.SchedulerConf{KubeConfig: kubeconfig}, false)
}
