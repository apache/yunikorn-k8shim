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
	v1 "k8s.io/api/core/v1"
	apis "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func TestKubeClientMockUpdateStatus(t *testing.T) {
	setPending := func(status *v1.PodStatus) { status.Phase = v1.PodPending }
	claims := []v1.PodResourceClaimStatus{{Name: "gpu", ResourceClaimName: new("pod-gpu")}}

	t.Run("stored pod", func(t *testing.T) {
		mock := NewKubeClientMock(false)
		stored := &v1.Pod{ObjectMeta: apis.ObjectMeta{Name: "pod", Namespace: "ns"}}
		stored.Status.ResourceClaimStatuses = claims
		_, err := mock.Create(t.Context(), stored)
		assert.NilError(t, err)

		stale := &v1.Pod{ObjectMeta: apis.ObjectMeta{Name: "pod", Namespace: "ns"}}
		updated, err := mock.UpdateStatus(t.Context(), stale, setPending)
		assert.NilError(t, err)
		assert.Equal(t, v1.PodPending, updated.Status.Phase)
		assert.DeepEqual(t, claims, updated.Status.ResourceClaimStatuses)
		assert.Equal(t, v1.PodPhase(""), stored.Status.Phase, "stored pod must not be changed in place")
		got, err := mock.Get("ns", "pod")
		assert.NilError(t, err)
		assert.Equal(t, updated, got)
	})

	t.Run("new pod", func(t *testing.T) {
		mock := NewKubeClientMock(false)
		pod := &v1.Pod{ObjectMeta: apis.ObjectMeta{Name: "pod", Namespace: "ns"}}
		updated, err := mock.UpdateStatus(t.Context(), pod, setPending)
		assert.NilError(t, err)
		assert.Equal(t, v1.PodPending, updated.Status.Phase)
		got, err := mock.Get("ns", "pod")
		assert.NilError(t, err)
		assert.Equal(t, updated, got)
	})
}
