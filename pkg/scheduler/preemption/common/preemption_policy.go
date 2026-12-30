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

package common

import (
	"time"

	"github.com/go-logr/logr"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"

	kueue "sigs.k8s.io/kueue/apis/kueue/v1beta2"
	"sigs.k8s.io/kueue/pkg/controller/constants"
	"sigs.k8s.io/kueue/pkg/features"
	"sigs.k8s.io/kueue/pkg/util/priority"
	"sigs.k8s.io/kueue/pkg/workload"
)

const timestampPreemptionBuffer = 5 * time.Minute

// IsSparkConnectWorkload identifies workloads owned by the C2 integration.
func IsSparkConnectWorkload(wl *kueue.Workload) bool {
	if !features.Enabled(features.SparkConnectIntegration) {
		return false
	}
	owner := metav1.GetControllerOfNoCopy(wl)
	return owner != nil && owner.Kind == "SparkConnect" &&
		schema.FromAPIVersionAndKind(owner.APIVersion, owner.Kind).Group == "sparkoperator.k8s.io"
}

func SatisfiesPreemptionPolicy(log logr.Logger, preemptor, candidate *kueue.Workload, workloadOrdering workload.Ordering, policy kueue.PreemptionPolicy) bool {
	if IsSparkConnectWorkload(candidate) && candidate.Annotations[constants.SparkConnectPreemptibleAnnotation] != "true" {
		return false
	}
	preemptorPriority := priority.EffectivePriority(log, preemptor)
	candidatePriority := priority.EffectivePriority(log, candidate)

	lowerPriority := preemptorPriority > candidatePriority
	if policy == kueue.PreemptionPolicyLowerPriority {
		return lowerPriority
	}
	if policy == kueue.PreemptionPolicyLowerOrNewerEqualPriority {
		preemptorTS := workloadOrdering.GetQueueOrderTimestamp(preemptor)
		candidateTS := workloadOrdering.GetQueueOrderTimestamp(candidate)
		newerEqualPriority := (preemptorPriority == candidatePriority) && preemptorTS.Before(candidateTS)
		if newerEqualPriority && features.Enabled(features.SchedulerTimestampPreemptionBuffer) {
			newerEqualPriority = candidateTS.Sub(preemptorTS.Time) > timestampPreemptionBuffer
		}
		return lowerPriority || newerEqualPriority
	}
	return policy == kueue.PreemptionPolicyAny
}
