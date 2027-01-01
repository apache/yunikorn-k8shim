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

package support

import (
	"testing"

	"gotest.tools/v3/assert"
	storagev1 "k8s.io/api/storage/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	apis "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/informers"
	"k8s.io/client-go/kubernetes/fake"
)

func TestNewCSIManager(t *testing.T) {
	informer := informers.NewSharedInformerFactory(fake.NewClientset(), 0).Storage().V1().CSINodes()
	node := &storagev1.CSINode{ObjectMeta: apis.ObjectMeta{Name: "host0001"}}
	assert.NilError(t, informer.Informer().GetIndexer().Add(node))
	lister := NewCSIManager(informer.Lister()).CSINodes()

	nodes, err := lister.List()
	assert.NilError(t, err)
	assert.Equal(t, len(nodes), 1)
	assert.Equal(t, nodes[0], node)

	got, err := lister.Get("host0001")
	assert.NilError(t, err)
	assert.Equal(t, got, node)

	_, err = lister.Get("host0002")
	assert.Assert(t, apierrors.IsNotFound(err), "unexpected error: %v", err)
}
