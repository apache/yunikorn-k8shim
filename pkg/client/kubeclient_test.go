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
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"gotest.tools/v3/assert"
	v1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	apis "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
)

func TestUpdateStatusGetFailureDoesNotPanic(t *testing.T) {
	for _, tc := range []struct {
		name       string
		statusCode int
		statusErr  *apierrors.StatusError
		check      func(t *testing.T, err error)
	}{
		{
			name:       "not found",
			statusCode: http.StatusNotFound,
			statusErr:  apierrors.NewNotFound(schema.GroupResource{Resource: "pods"}, "pod-1"),
			check: func(t *testing.T, err error) {
				assert.Assert(t, apierrors.IsNotFound(err), "expected NotFound, got: %v", err)
			},
		},
		{
			name:       "internal server error",
			statusCode: http.StatusInternalServerError,
			statusErr:  apierrors.NewInternalError(fmt.Errorf("apiserver unavailable")),
			check: func(t *testing.T, err error) {
				assert.Assert(t, err != nil)
				assert.Assert(t, !apierrors.IsNotFound(err))
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			getCalls := 0
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				assert.Equal(t, http.MethodGet, r.Method)
				getCalls++
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(tc.statusCode)
				assert.NilError(t, json.NewEncoder(w).Encode(&tc.statusErr.ErrStatus))
			}))
			t.Cleanup(server.Close)

			kubeClient := SchedulerKubeClient{clientSet: kubernetes.NewForConfigOrDie(&rest.Config{Host: server.URL})}
			pod := &v1.Pod{
				ObjectMeta: apis.ObjectMeta{Name: "pod-1", Namespace: "default"},
				Status: v1.PodStatus{
					Phase: v1.PodPending,
					Conditions: []v1.PodCondition{{
						Type:   v1.PodScheduled,
						Status: v1.ConditionFalse,
						Reason: "Unschedulable",
					}},
				},
			}

			updated, err := kubeClient.UpdateStatus(context.Background(), pod, func(*v1.PodStatus) {})
			tc.check(t, err)
			assert.Equal(t, pod, updated, "on failure UpdateStatus should return the input pod")
			assert.Equal(t, 1, getCalls, "Get failures must not be retried as conflicts")
		})
	}
}

func TestUpdateStatusUpdatesLatestPod(t *testing.T) {
	for _, tc := range []struct {
		name     string
		uid      types.UID
		updated  bool
		conflict bool
	}{
		{name: "same pod", uid: "uid-1", updated: true},
		{name: "same pod after a conflict", uid: "uid-1", updated: true, conflict: true},
		{name: "recreated pod", uid: "uid-0", updated: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			claimStatuses := []v1.PodResourceClaimStatus{{Name: "gpu", ResourceClaimName: new("pod-1-gpu")}}
			stored := &v1.Pod{
				TypeMeta:   apis.TypeMeta{Kind: "Pod", APIVersion: "v1"},
				ObjectMeta: apis.ObjectMeta{Name: "pod-1", Namespace: "default", UID: "uid-1"},
				Status:     v1.PodStatus{Phase: v1.PodPending},
			}
			// with a conflict, another writer adds the claim status between the read and the first write
			conflict := tc.conflict
			if !conflict {
				stored.Status.ResourceClaimStatuses = claimStatuses
			}
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method == http.MethodPut {
					if conflict {
						conflict = false
						stored.Status.ResourceClaimStatuses = claimStatuses
						w.WriteHeader(http.StatusConflict)
						return
					}
					var sent v1.Pod
					assert.Check(t, json.NewDecoder(r.Body).Decode(&sent))
					stored.Status = sent.Status
				}
				w.Header().Set("Content-Type", "application/json")
				assert.Check(t, json.NewEncoder(w).Encode(stored))
			}))
			t.Cleanup(server.Close)
			config := &rest.Config{Host: server.URL, ContentConfig: rest.ContentConfig{ContentType: "application/json"}}
			kubeClient := SchedulerKubeClient{clientSet: kubernetes.NewForConfigOrDie(config)}
			pod := &v1.Pod{ObjectMeta: apis.ObjectMeta{Name: "pod-1", Namespace: "default", UID: tc.uid}}
			condition := v1.PodCondition{Type: v1.PodScheduled, Status: v1.ConditionFalse, Reason: v1.PodReasonUnschedulable}

			_, err := kubeClient.UpdateStatus(t.Context(), pod, func(status *v1.PodStatus) {
				status.Conditions = append(status.Conditions, condition)
			})
			if !tc.updated {
				assert.ErrorContains(t, err, "has UID uid-1")
				assert.Equal(t, len(stored.Status.Conditions), 0, "a recreated pod must not be updated")
				return
			}
			assert.NilError(t, err)
			assert.DeepEqual(t, stored.Status.Conditions, []v1.PodCondition{condition})
			assert.DeepEqual(t, stored.Status.ResourceClaimStatuses, claimStatuses)
		})
	}
}

func TestGetFailureDoesNotPanic(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, http.MethodGet, r.Method)
		statusErr := apierrors.NewNotFound(schema.GroupResource{Resource: "pods"}, "missing-pod")
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusNotFound)
		assert.NilError(t, json.NewEncoder(w).Encode(&statusErr.ErrStatus))
	}))
	t.Cleanup(server.Close)

	kubeClient := SchedulerKubeClient{clientSet: kubernetes.NewForConfigOrDie(&rest.Config{Host: server.URL})}
	pod, err := kubeClient.Get("default", "missing-pod")
	assert.Assert(t, apierrors.IsNotFound(err), "expected NotFound, got: %v", err)
	assert.Assert(t, pod == nil)
}

func TestUpdateStatusCancelledWhileAPIServerHangs(t *testing.T) {
	for _, hangOn := range []string{http.MethodGet, http.MethodPut} {
		t.Run(hangOn, func(t *testing.T) {
			pod := &v1.Pod{
				TypeMeta:   apis.TypeMeta{Kind: "Pod", APIVersion: "v1"},
				ObjectMeta: apis.ObjectMeta{Name: "pod-1", Namespace: "default"},
			}
			received := make(chan struct{})
			aborted := make(chan struct{})
			release := make(chan struct{})
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method != hangOn {
					w.Header().Set("Content-Type", "application/json")
					assert.NilError(t, json.NewEncoder(w).Encode(pod))
					return
				}
				// the server only notices the client going away once the request body is consumed
				_, err := io.Copy(io.Discard, r.Body)
				assert.NilError(t, err)
				close(received)
				select {
				case <-r.Context().Done():
					close(aborted)
				case <-release:
				}
			}))
			t.Cleanup(server.Close)
			t.Cleanup(func() { close(release) })
			kubeClient := SchedulerKubeClient{clientSet: kubernetes.NewForConfigOrDie(&rest.Config{Host: server.URL})}

			ctx, cancel := context.WithCancel(context.Background())
			done := make(chan error, 1)
			go func() {
				_, err := kubeClient.UpdateStatus(ctx, pod, func(*v1.PodStatus) {})
				done <- err
			}()
			<-received
			cancel()

			select {
			case err := <-done:
				assert.Assert(t, err != nil)
			case <-time.After(10 * time.Second):
				t.Fatal("UpdateStatus did not return after its context was cancelled")
			}
			select {
			case <-aborted:
			case <-time.After(10 * time.Second):
				t.Fatal("the hanging request was not aborted")
			}
		})
	}
}

type placeholderRequestTransport func(*http.Request) (*http.Response, error)

func (f placeholderRequestTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	return f(req)
}

func TestSchedulerKubeClientPlaceholderRequestsCancellation(t *testing.T) {
	for _, operation := range []string{"create", "delete"} {
		t.Run(operation, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			requestStarted := make(chan struct{})
			release := make(chan struct{})
			defer close(release)
			clientSet, err := kubernetes.NewForConfig(&rest.Config{
				Host: "https://kubernetes.invalid",
				Transport: placeholderRequestTransport(func(req *http.Request) (*http.Response, error) {
					close(requestStarted)
					select {
					case <-req.Context().Done():
						return nil, req.Context().Err()
					case <-release:
						return nil, context.DeadlineExceeded
					}
				}),
			})
			assert.NilError(t, err)
			kubeClient := SchedulerKubeClient{clientSet: clientSet}
			pod := &v1.Pod{ObjectMeta: apis.ObjectMeta{Namespace: "test", Name: "placeholder"}}
			done := make(chan error, 1)
			go func() {
				if operation == "create" {
					_, err := kubeClient.Create(ctx, pod)
					done <- err
				} else {
					done <- kubeClient.Delete(ctx, pod)
				}
			}()
			select {
			case <-requestStarted:
			case <-time.After(time.Second):
				t.Fatal("Kubernetes request did not start")
			}
			cancel()
			select {
			case err := <-done:
				assert.ErrorIs(t, err, context.Canceled)
			case <-time.After(time.Second):
				t.Fatal("Kubernetes request did not receive cancellation")
			}
		})
	}
}

func TestSchedulerKubeClientDeleteUIDPrecondition(t *testing.T) {
	t.Run("sets UID precondition when pod UID is present", func(t *testing.T) {
		var gotOpts apis.DeleteOptions
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			assert.Equal(t, http.MethodDelete, r.Method)
			assert.Equal(t, "/api/v1/namespaces/default/pods/foreign-1", r.URL.Path)
			assert.NilError(t, json.NewDecoder(r.Body).Decode(&gotOpts))
			w.Header().Set("Content-Type", "application/json")
			assert.NilError(t, json.NewEncoder(w).Encode(&apis.Status{Status: apis.StatusSuccess}))
		}))
		t.Cleanup(server.Close)

		kubeClient := SchedulerKubeClient{clientSet: kubernetes.NewForConfigOrDie(&rest.Config{
			Host:          server.URL,
			ContentConfig: rest.ContentConfig{ContentType: "application/json"},
		})}
		pod := &v1.Pod{
			ObjectMeta: apis.ObjectMeta{
				Namespace: "default",
				Name:      "foreign-1",
				UID:       types.UID("uid-foreign-1"),
			},
		}
		assert.NilError(t, kubeClient.Delete(t.Context(), pod))
		assert.Assert(t, gotOpts.Preconditions != nil, "expected DeleteOptions.Preconditions to be populated")
		assert.Assert(t, gotOpts.Preconditions.UID != nil, "expected DeleteOptions.Preconditions.UID to be populated")
		assert.Equal(t, types.UID("uid-foreign-1"), *gotOpts.Preconditions.UID)
	})

	t.Run("omits UID precondition when pod UID is empty", func(t *testing.T) {
		var gotOpts apis.DeleteOptions
		var rawBody []byte
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			assert.Equal(t, http.MethodDelete, r.Method)
			var err error
			rawBody, err = io.ReadAll(r.Body)
			assert.NilError(t, err)
			if len(rawBody) > 0 {
				assert.NilError(t, json.Unmarshal(rawBody, &gotOpts))
			}
			w.Header().Set("Content-Type", "application/json")
			assert.NilError(t, json.NewEncoder(w).Encode(&apis.Status{Status: apis.StatusSuccess}))
		}))
		t.Cleanup(server.Close)

		kubeClient := SchedulerKubeClient{clientSet: kubernetes.NewForConfigOrDie(&rest.Config{
			Host:          server.URL,
			ContentConfig: rest.ContentConfig{ContentType: "application/json"},
		})}
		pod := &v1.Pod{ObjectMeta: apis.ObjectMeta{Namespace: "default", Name: "pod-no-uid"}}
		assert.NilError(t, kubeClient.Delete(t.Context(), pod))
		assert.Assert(t, gotOpts.Preconditions == nil, "expected nil Preconditions when UID is empty")
	})

	t.Run("propagates NotFound and Conflict errors cleanly", func(t *testing.T) {
		statusErr := apierrors.NewConflict(schema.GroupResource{Resource: "pods"}, "foreign-1", nil)
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusConflict)
			assert.NilError(t, json.NewEncoder(w).Encode(&statusErr.ErrStatus))
		}))
		t.Cleanup(server.Close)

		kubeClient := SchedulerKubeClient{clientSet: kubernetes.NewForConfigOrDie(&rest.Config{Host: server.URL})}
		pod := &v1.Pod{
			ObjectMeta: apis.ObjectMeta{
				Namespace: "default",
				Name:      "foreign-1",
				UID:       types.UID("uid-stale"),
			},
		}
		err := kubeClient.Delete(t.Context(), pod)
		assert.Assert(t, apierrors.IsConflict(err), "expected Conflict error, got: %v", err)
	})
}
