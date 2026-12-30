/*
Copyright The Kubernetes Authors.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package preemption

import (
	"slices"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	clocktesting "k8s.io/utils/clock/testing"

	config "sigs.k8s.io/kueue/apis/config/v1beta2"
	kueue "sigs.k8s.io/kueue/apis/kueue/v1beta2"
	schdcache "sigs.k8s.io/kueue/pkg/cache/scheduler"
	"sigs.k8s.io/kueue/pkg/controller/constants"
	"sigs.k8s.io/kueue/pkg/features"
	"sigs.k8s.io/kueue/pkg/scheduler/flavorassigner"
	preemptexpectations "sigs.k8s.io/kueue/pkg/scheduler/preemption/expectations"
	utiltesting "sigs.k8s.io/kueue/pkg/util/testing"
	utiltestingapi "sigs.k8s.io/kueue/pkg/util/testing/v1beta2"
	"sigs.k8s.io/kueue/pkg/workload"
)

func TestSparkConnectPreemptionTargets(t *testing.T) {
	cases := map[string]struct {
		gate, optIn bool
		demand      int32
		want        []string
	}{
		"protect SparkConnect when batch cannot free enough quota":               {gate: true, demand: 8},
		"choose batch even when opted-in SparkConnect has lower priority":        {gate: true, optIn: true, demand: 4, want: []string{"batch"}},
		"fall back to opted-in SparkConnect when batch cannot free enough quota": {gate: true, optIn: true, demand: 8, want: []string{"batch", "interactive"}},
		"keep ordinary victim selection when integration is disabled":            {demand: 4, want: []string{"interactive"}},
	}
	for _, fair := range []bool{false, true} {
		mode := "classical"
		if fair {
			mode = "fair sharing"
		}
		t.Run(mode, func(t *testing.T) {
			for name, tc := range cases {
				t.Run(name, func(t *testing.T) {
					features.SetFeatureGateDuringTest(t, features.SparkConnectIntegration, tc.gate)
					ctx, log := utiltesting.ContextWithLog(t)
					now := time.Now()
					cq := utiltestingapi.MakeClusterQueue("cq").
						ResourceGroup(*utiltestingapi.MakeFlavorQuotas("default").Resource(corev1.ResourceCPU, "8").Obj()).
						Preemption(kueue.ClusterQueuePreemption{WithinClusterQueue: kueue.PreemptionPolicyLowerPriority}).Obj()
					admitted := func(name string, priority int32) *utiltestingapi.WorkloadWrapper {
						pod := utiltestingapi.MakePodSet(kueue.DefaultPodSetName, 4).Request(corev1.ResourceCPU, "1").Obj()
						assignment := utiltestingapi.MakePodSetAssignment(kueue.DefaultPodSetName).Assignment(corev1.ResourceCPU, "default", "4").Count(4).Obj()
						return utiltestingapi.MakeWorkload(name, "").Priority(priority).PodSets(*pod).
							ReserveQuotaAt(utiltestingapi.MakeAdmission("cq").PodSets(assignment).Obj(), now)
					}
					interactive := admitted("interactive", -2).ControllerReference(schema.GroupVersionKind{Group: "sparkoperator.k8s.io", Version: "v1alpha1", Kind: "SparkConnect"}, "connect", "connect-uid")
					if tc.optIn {
						interactive.Annotation(constants.SparkConnectPreemptibleAnnotation, "true")
					}
					cl := utiltesting.NewClientBuilder().WithObjects(admitted("batch", -1).Obj(), interactive.Obj()).Build()
					cache := schdcache.New(cl)
					cache.AddOrUpdateResourceFlavor(log, utiltestingapi.MakeResourceFlavor("default").Obj())
					if err := cache.AddClusterQueue(ctx, cq); err != nil {
						t.Fatal(err)
					}
					snap, err := cache.Snapshot(ctx)
					if err != nil {
						t.Fatal(err)
					}
					incoming := utiltestingapi.MakeWorkload("incoming", "").Priority(10).
						PodSets(*utiltestingapi.MakePodSet(kueue.DefaultPodSetName, int(tc.demand)).Request(corev1.ResourceCPU, "1").Obj()).Obj()
					info := workload.NewInfo(log, incoming)
					info.ClusterQueue = "cq"
					assignment := flavorassigner.Assignment{PodSets: []flavorassigner.PodSetAssignment{{
						Name: kueue.DefaultPodSetName, Count: tc.demand, Flavors: flavorassigner.ResourceAssignment{corev1.ResourceCPU: {Name: "default", Mode: flavorassigner.Preempt}},
					}}}
					var fs *config.FairSharing
					if fair {
						fs = &config.FairSharing{PreemptionStrategies: []config.PreemptionStrategy{config.LessThanOrEqualToFinalShare}}
					}
					p := New(cl, workload.Ordering{}, &utiltesting.EventRecorder{}, fs, false, clocktesting.NewFakeClock(now), nil, preemptexpectations.New(), nil)
					var got []string
					for _, target := range p.GetTargets(log, *info, assignment, snap) {
						got = append(got, target.WorkloadInfo.Obj.Name)
					}
					slices.Sort(got)
					if diff := cmp.Diff(tc.want, got); diff != "" {
						t.Errorf("victims (-want +got):\n%s", diff)
					}
				})
			}
		})
	}
}
