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

package test

import (
	"testing"

	"gotest.tools/v3/assert"
	"k8s.io/klog/v2"
	"k8s.io/kubernetes/pkg/scheduler/framework/plugins/volumebinding"
)

func TestVolumeBinderMock_GetVolumeClaimsCallCount(t *testing.T) {
	binder := NewVolumeBinderMock()
	assert.Equal(t, int32(0), binder.GetVolumeClaimsCallCount())

	_, err := binder.GetPodVolumeClaims(klog.NewKlogr(), nil)
	assert.NilError(t, err)
	assert.Equal(t, int32(1), binder.GetVolumeClaimsCallCount())

	_, err = binder.GetPodVolumeClaims(klog.NewKlogr(), nil)
	assert.NilError(t, err)
	assert.Equal(t, int32(2), binder.GetVolumeClaimsCallCount(), "call count must increment on every invocation")
}

func TestVolumeBinderMock_Hooks(t *testing.T) {
	binder := NewVolumeBinderMock()
	var found, reverted, bound int
	binder.MockFindPodVolumesFn(func() { found++ })
	binder.MockRevertAssumedPodVolumesFn(func() { reverted++ })
	binder.MockBindPodVolumesFn(func() { bound++ })

	_, _, err := binder.FindPodVolumes(klog.NewKlogr(), nil, nil, nil)
	assert.NilError(t, err)
	assert.Equal(t, 1, found, "find hook not called")

	podVolumes := &volumebinding.PodVolumes{}
	binder.RevertAssumedPodVolumes(podVolumes)
	assert.Equal(t, 1, reverted, "revert hook not called")
	assert.Equal(t, 1, binder.RevertCalledCount())
	assert.Equal(t, podVolumes, binder.RevertedPodVolumes(), "reverted pod volumes not recorded")

	assert.NilError(t, binder.BindPodVolumes(t.Context(), nil, nil))
	assert.Equal(t, 1, bound, "bind hook not called")
	assert.Equal(t, int32(1), binder.GetBindCount())
}
