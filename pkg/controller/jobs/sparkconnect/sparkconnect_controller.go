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

package sparkconnect

import (
	"context"
	"fmt"

	sparkv1alpha1 "github.com/kubeflow/spark-operator/v2/api/v1alpha1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	kueue "sigs.k8s.io/kueue/apis/kueue/v1beta2"
	controllerconstants "sigs.k8s.io/kueue/pkg/controller/constants"
	"sigs.k8s.io/kueue/pkg/controller/jobframework"
	"sigs.k8s.io/kueue/pkg/features"
	"sigs.k8s.io/kueue/pkg/podset"
	"sigs.k8s.io/kueue/pkg/workload"
)

const (
	FrameworkName           = "sparkoperator.k8s.io/sparkconnect"
	serverPodSetName        = "server"
	executorPodSetName      = "executor"
	preemptibleAnnotation   = controllerconstants.SparkConnectPreemptibleAnnotation
	parentUIDAnnotation     = "kueue.x-k8s.io/spark-connect-parent-uid"
	idleTimeoutAnnotation   = "kueue.x-k8s.io/spark-connect-idle-timeout"
	idleSuspendedAnnotation = "kueue.x-k8s.io/spark-connect-idle-suspended"
	sparkConnectNameLabel   = "sparkoperator.k8s.io/connect-name"
)

var gvk = sparkv1alpha1.GroupVersion.WithKind("SparkConnect")

func init() {
	utilruntime.Must(jobframework.RegisterIntegration(FrameworkName, jobframework.IntegrationCallbacks{
		SetupIndexes:                    SetupIndexes,
		NewJob:                          NewJob,
		NewReconciler:                   NewReconciler,
		SetupWebhook:                    SetupWebhook,
		NewAdditionalReconcilers:        []jobframework.ReconcilerFactory{newPodReconciler, newIdleReconciler},
		JobType:                         &sparkv1alpha1.SparkConnect{},
		AddToScheme:                     sparkv1alpha1.AddToScheme,
		CanSupportIntegration:           CanSupportIntegration,
		ImplicitlyEnabledFrameworkNames: []string{"pod"},
	}))
}

// +kubebuilder:rbac:groups=sparkoperator.k8s.io,resources=sparkconnects,verbs=get;list;watch;update;patch;delete

func NewJob() jobframework.GenericJob { return &SparkConnect{} }

var NewReconciler = jobframework.NewGenericReconcilerFactory(NewJob)

type SparkConnect sparkv1alpha1.SparkConnect

var _ jobframework.GenericJob = (*SparkConnect)(nil)
var _ jobframework.JobWithPodLabelSelector = (*SparkConnect)(nil)
var _ jobframework.JobWithWorkloadAnnotations = (*SparkConnect)(nil)
var _ jobframework.JobWithWorkloadActivationSync = (*SparkConnect)(nil)

func (j *SparkConnect) Object() client.Object { return (*sparkv1alpha1.SparkConnect)(j) }

// IsSuspended stays false while C1 is still deleting the child Pods. Kueue
// keeps the reservation until C1 reports that cleanup has completed.
func (j *SparkConnect) IsSuspended() bool {
	return ptr.Deref(j.Spec.Suspend, false) && j.Status.State == sparkv1alpha1.SparkConnectStateSuspended
}

func (j *SparkConnect) IsActive() bool {
	if !ptr.Deref(j.Spec.Suspend, false) {
		return true
	}
	return j.Status.State != "" && !j.IsSuspended() && j.Status.State != sparkv1alpha1.SparkConnectStateFailed
}

func (j *SparkConnect) Suspend() { j.Spec.Suspend = ptr.To(true) }

func (j *SparkConnect) GVK() schema.GroupVersionKind { return gvk }

func (j *SparkConnect) PodLabelSelector() string {
	return fmt.Sprintf("%s=%s", sparkConnectNameLabel, j.Name)
}

func (j *SparkConnect) WorkloadAnnotations() map[string]string {
	if !j.IsPreemptible() {
		return nil
	}
	return map[string]string{preemptibleAnnotation: "true"}
}

func (j *SparkConnect) Finished(context.Context) (message string, success, finished bool) {
	if j.Status.State == sparkv1alpha1.SparkConnectStateFailed {
		return "SparkConnect server failed", false, true
	}
	return "", false, false
}

func (j *SparkConnect) IsPreemptible() bool {
	return j.Annotations[preemptibleAnnotation] == "true"
}

// SyncWorkloadActivation deactivates the Workload after teardown and only
// reactivates Workloads that C2 deactivated for idle suspension.
func (j *SparkConnect) SyncWorkloadActivation(wl *kueue.Workload) bool {
	idle := j.Annotations[idleSuspendedAnnotation] == "true"
	if idle && j.IsSuspended() && workload.IsActive(wl) {
		wl.Spec.Active = ptr.To(false)
		metav1.SetMetaDataAnnotation(&wl.ObjectMeta, idleSuspendedAnnotation, "true")
		return true
	}
	if !idle && wl.Annotations[idleSuspendedAnnotation] == "true" {
		wl.Spec.Active = ptr.To(true)
		delete(wl.Annotations, idleSuspendedAnnotation)
		return true
	}
	return false
}

func (j *SparkConnect) PodsReady(context.Context, client.Client) bool {
	return j.Status.State == sparkv1alpha1.SparkConnectStateReady
}

func (j *SparkConnect) PodSets(ctx context.Context, _ client.Client) ([]kueue.PodSet, error) {
	return buildPodSets((*sparkv1alpha1.SparkConnect)(j))
}

func (j *SparkConnect) RunWithPodSetsInfo(_ context.Context, _ client.Client, infos []podset.PodSetInfo) error {
	if len(infos) != 2 {
		return podset.BadPodSetsInfoLenError(2, len(infos))
	}
	if j.Spec.Server.Template == nil {
		j.Spec.Server.Template = &corev1.PodTemplateSpec{}
	}
	if j.Spec.Executor.Template == nil {
		j.Spec.Executor.Template = &corev1.PodTemplateSpec{}
	}
	if err := applyPodSetInfo(j.Spec.Server.Template, infos[0]); err != nil {
		return err
	}
	if err := applyPodSetInfo(j.Spec.Executor.Template, infos[1]); err != nil {
		return err
	}
	j.Spec.Server.Template.Annotations[parentUIDAnnotation] = string(j.UID)
	j.Spec.Executor.Template.Annotations[parentUIDAnnotation] = string(j.UID)
	j.Spec.Suspend = ptr.To(false)
	return nil
}

func (j *SparkConnect) RestorePodSetsInfo(infos []podset.PodSetInfo) bool {
	if len(infos) != 2 {
		return false
	}
	if j.Spec.Server.Template == nil {
		j.Spec.Server.Template = &corev1.PodTemplateSpec{}
	}
	if j.Spec.Executor.Template == nil {
		j.Spec.Executor.Template = &corev1.PodTemplateSpec{}
	}
	serverChanged := restorePodSetInfo(j.Spec.Server.Template, infos[0])
	executorChanged := restorePodSetInfo(j.Spec.Executor.Template, infos[1])
	return serverChanged || executorChanged
}

func SetupIndexes(ctx context.Context, indexer client.FieldIndexer) error {
	return jobframework.SetupWorkloadOwnerIndex(ctx, indexer, gvk)
}

func GetWorkloadNameForSparkConnect(name string, uid types.UID) string {
	return jobframework.GetWorkloadNameForOwnerWithGVK(name, uid, gvk)
}

func CanSupportIntegration(_ ...jobframework.Option) (bool, error) {
	if !features.Enabled(features.SparkConnectIntegration) {
		return false, fmt.Errorf("%s integration requires the SparkConnectIntegration feature gate", FrameworkName)
	}
	return true, nil
}

func fromObject(obj runtime.Object) *SparkConnect {
	return (*SparkConnect)(obj.(*sparkv1alpha1.SparkConnect))
}
