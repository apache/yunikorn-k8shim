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

package admission

import (
	"context"
	"testing"
	"time"

	"gotest.tools/v3/assert"
	v1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/apache/yunikorn-k8shim/pkg/client"
	"github.com/apache/yunikorn-k8shim/pkg/common/constants"
	"github.com/apache/yunikorn-k8shim/pkg/common/utils"
)

const testNS = "test-ns"

func TestEnableYuniKorn(t *testing.T) {
	cache, nsErr := NewNamespaceCache(nil)
	assert.NilError(t, nsErr)
	cache.nameSpaces["notset"] = UNSET
	cache.nameSpaces["disabled"] = FALSE
	cache.nameSpaces["enabled"] = TRUE

	assert.Equal(t, UNSET, cache.enableYuniKorn("missing"))
	assert.Equal(t, UNSET, cache.enableYuniKorn("notset"))
	assert.Equal(t, FALSE, cache.enableYuniKorn("disabled"))
	assert.Equal(t, TRUE, cache.enableYuniKorn("enabled"))
}

func TestNamespaceHandlers(t *testing.T) {
	kubeClient := client.NewKubeClientMock(false)

	informers := NewInformers(kubeClient, "default")
	cache, nsErr := NewNamespaceCache(informers.Namespace)
	assert.NilError(t, nsErr)
	informers.Start()
	defer informers.Stop()

	// nothing in the cache
	assert.Equal(t, UNSET, cache.enableYuniKorn(testNS), "cache should have been empty")

	ns := &v1.Namespace{
		ObjectMeta: metav1.ObjectMeta{
			Name:        testNS,
			Annotations: map[string]string{"key": "value"},
		},
	}

	nsInterface := kubeClient.GetClientSet().CoreV1().Namespaces()

	// validate OnAdd
	_, err := nsInterface.Create(context.Background(), ns, metav1.CreateOptions{})
	assert.NilError(t, err)

	err = utils.WaitForCondition(func() bool {
		return cache.namespaceExists(testNS)
	}, 10*time.Millisecond, 5*time.Second)
	assert.NilError(t, err)

	assert.Equal(t, UNSET, cache.enableYuniKorn(testNS), "cache should have contained NS")

	// validate OnUpdate
	ns2 := ns.DeepCopy()
	ns2.Annotations = map[string]string{constants.AnnotationEnableYuniKorn: constants.True}

	_, err = nsInterface.Update(context.Background(), ns2, metav1.UpdateOptions{})
	assert.NilError(t, err)

	err = utils.WaitForCondition(func() bool {
		return cache.enableYuniKorn(testNS) == TRUE
	}, 10*time.Millisecond, 5*time.Second)
	assert.NilError(t, err)

	// Removing the annotation restores namespace filtering.
	_, err = nsInterface.Update(context.Background(), ns, metav1.UpdateOptions{})
	assert.NilError(t, err)

	err = utils.WaitForCondition(func() bool {
		return cache.enableYuniKorn(testNS) == UNSET
	}, 10*time.Millisecond, 5*time.Second)
	assert.NilError(t, err, "enable should have been cleared")

	// validate OnDelete
	err = nsInterface.Delete(context.Background(), ns.Name, metav1.DeleteOptions{})
	assert.NilError(t, err)

	err = utils.WaitForCondition(func() bool {
		return !cache.namespaceExists(testNS)
	}, 10*time.Millisecond, 5*time.Second)
	assert.NilError(t, err, "ns not removed from cache")
}

func TestGetEnableYuniKorn(t *testing.T) {
	tests := []struct {
		name        string
		annotations map[string]string
		want        triState
	}{
		{"no annotations", nil, UNSET},
		{"unrelated annotation", map[string]string{"key": "value"}, UNSET},
		{"invalid value", map[string]string{constants.AnnotationEnableYuniKorn: "unknown"}, FALSE},
		{"enabled", map[string]string{constants.AnnotationEnableYuniKorn: constants.True}, TRUE},
		{"disabled", map[string]string{constants.AnnotationEnableYuniKorn: constants.False}, FALSE},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			assert.Equal(t, getEnableYuniKorn(test.annotations), test.want)
		})
	}
}
