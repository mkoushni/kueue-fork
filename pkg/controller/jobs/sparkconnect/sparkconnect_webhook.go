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
	"strconv"

	sparkv1alpha1 "github.com/kubeflow/spark-operator/v2/api/v1alpha1"
	sparkcommon "github.com/kubeflow/spark-operator/v2/pkg/common"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/util/validation/field"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"

	kueue "sigs.k8s.io/kueue/apis/kueue/v1beta2"
	qcache "sigs.k8s.io/kueue/pkg/cache/queue"
	"sigs.k8s.io/kueue/pkg/controller/jobframework"
	"sigs.k8s.io/kueue/pkg/resources"
	"sigs.k8s.io/kueue/pkg/util/webhook"
	"sigs.k8s.io/kueue/pkg/workload"
)

type SparkConnectWebhook struct {
	client                       client.Client
	reader                       client.Reader
	queues                       *qcache.Manager
	manageJobsWithoutQueueName   bool
	managedJobsNamespaceSelector labels.Selector
}

func SetupWebhook(mgr ctrl.Manager, opts ...jobframework.Option) error {
	options := jobframework.ProcessOptions(opts...)
	wh := &SparkConnectWebhook{
		client:                       mgr.GetClient(),
		reader:                       mgr.GetAPIReader(),
		queues:                       options.Queues,
		manageJobsWithoutQueueName:   options.ManageJobsWithoutQueueName,
		managedJobsNamespaceSelector: options.ManagedJobsNamespaceSelector,
	}
	obj := &sparkv1alpha1.SparkConnect{}
	if options.NoopWebhook {
		return webhook.SetupNoopWebhook(mgr, obj)
	}
	return ctrl.NewWebhookManagedBy(mgr, obj).
		WithDefaulter(wh).
		WithValidator(wh).
		WithLogConstructor(jobframework.WebhookLogConstructor(fromObject(obj).GVK(), options.RoleTracker)).
		Complete()
}

func (w *SparkConnectWebhook) Default(ctx context.Context, obj *sparkv1alpha1.SparkConnect) error {
	job := fromObject(obj)
	if err := jobframework.ApplyDefaultLocalQueueWithManagedJobsNamespaceSelector(ctx, w.client, job.Object(), w.queues.DefaultLocalQueueExist, w.managedJobsNamespaceSelector); err != nil {
		return err
	}
	if err := jobframework.ApplyDefaultWorkloadPriorityClassWithManagedJobsNamespaceSelector(ctx, w.client, job.Object(), w.managedJobsNamespaceSelector); err != nil {
		return err
	}
	return jobframework.ApplyDefaultForSuspend(ctx, job, w.client, w.manageJobsWithoutQueueName, w.managedJobsNamespaceSelector)
}

// +kubebuilder:webhook:path=/mutate-sparkoperator-k8s-io-v1alpha1-sparkconnect,mutating=true,failurePolicy=fail,sideEffects=None,groups=sparkoperator.k8s.io,resources=sparkconnects,verbs=create,versions=v1alpha1,name=msparkconnect.kb.io,admissionReviewVersions=v1

func (w *SparkConnectWebhook) ValidateCreate(ctx context.Context, obj *sparkv1alpha1.SparkConnect) (admission.Warnings, error) {
	return nil, w.validate(ctx, obj).ToAggregate()
}

// +kubebuilder:webhook:path=/validate-sparkoperator-k8s-io-v1alpha1-sparkconnect,mutating=false,failurePolicy=fail,sideEffects=None,groups=sparkoperator.k8s.io,resources=sparkconnects,verbs=create;update,versions=v1alpha1,name=vsparkconnect.kb.io,admissionReviewVersions=v1

func (w *SparkConnectWebhook) ValidateUpdate(ctx context.Context, oldObj, newObj *sparkv1alpha1.SparkConnect) (admission.Warnings, error) {
	if jobframework.QueueNameForObject(oldObj) == "" && jobframework.QueueNameForObject(newObj) == "" && !w.manageJobsWithoutQueueName {
		return nil, nil
	}
	allErrs := jobframework.ValidateJobOnUpdate(fromObject(oldObj), fromObject(newObj), w.queues.DefaultLocalQueueExist)
	allErrs = append(allErrs, w.validate(ctx, newObj)...)
	if jobframework.QueueNameForObject(oldObj) != "" && jobframework.QueueNameForObject(newObj) == "" {
		allErrs = append(allErrs, field.Forbidden(field.NewPath("metadata", "labels"), "cannot remove the queue from a managed SparkConnect"))
	}
	if jobframework.QueueNameForObject(newObj) != "" {
		paths := field.NewPath("metadata", "annotations")
		if fromObject(oldObj).IsPreemptible() != fromObject(newObj).IsPreemptible() {
			allErrs = append(allErrs, field.Forbidden(paths.Key(preemptibleAnnotation), "preemption opt-in must be selected when the SparkConnect is created"))
		}
		if len(allErrs) == 0 {
			podSets, err := buildPodSets(newObj)
			if err != nil {
				return nil, err
			}
			if jobframework.QueueNameForObject(oldObj) != "" && oldObj.Status.State != sparkv1alpha1.SparkConnectStateSuspended {
				// A legacy object with invalid demand must be able to correct its spec.
				if previous, err := buildPodSets(oldObj); err == nil && !sameDemand(podSets, previous) {
					allErrs = append(allErrs, field.Forbidden(field.NewPath("spec"), "suspend the SparkConnect and wait for teardown before changing its resource demand"))
				}
			}
			start := !ptr.Deref(newObj.Spec.Suspend, false) &&
				(ptr.Deref(oldObj.Spec.Suspend, false) || jobframework.QueueNameForObject(oldObj) == "")
			resume := oldObj.Annotations[idleSuspendedAnnotation] == "true" && newObj.Annotations[idleSuspendedAnnotation] != "true"
			if start || resume {
				wl := &kueue.Workload{}
				err := w.reader.Get(ctx, workloadKey(newObj), wl)
				if err != nil && !apierrors.IsNotFound(err) {
					return nil, err
				}
				if start && (err != nil || !isAdmittedForStart(newObj, wl) ||
					oldObj.Annotations[idleSuspendedAnnotation] == "true" || newObj.Annotations[idleSuspendedAnnotation] == "true") {
					allErrs = append(allErrs, field.Forbidden(field.NewPath("spec", "suspend"), "SparkConnect can start only with an active admission"))
				}
				if start && err == nil && isAdmittedForStart(newObj, wl) && !sameDemand(podSets, wl.Spec.PodSets) {
					allErrs = append(allErrs, field.Forbidden(field.NewPath("spec"), "SparkConnect demand must match its admitted Workload"))
				}
				if resume && (newObj.Status.State != sparkv1alpha1.SparkConnectStateSuspended ||
					(err == nil && (workload.IsActive(wl) || workload.HasQuotaReservation(wl)))) {
					allErrs = append(allErrs, field.Forbidden(paths.Key(idleSuspendedAnnotation), "wait for suspension and quota release before requeueing"))
				}
			}
		}
	}
	return nil, allErrs.ToAggregate()
}

func (w *SparkConnectWebhook) ValidateDelete(context.Context, *sparkv1alpha1.SparkConnect) (admission.Warnings, error) {
	return nil, nil
}

func (w *SparkConnectWebhook) validate(_ context.Context, obj *sparkv1alpha1.SparkConnect) field.ErrorList {
	job := fromObject(obj)
	var allErrs field.ErrorList
	allErrs = append(allErrs, jobframework.ValidateJobOnCreate(job)...)
	if jobframework.QueueName(job) == "" {
		return allErrs
	}
	idleTimeout, ok := job.Annotations[idleTimeoutAnnotation]
	if !ok {
		allErrs = append(allErrs, field.Required(field.NewPath("metadata", "annotations").Key(idleTimeoutAnnotation), "set a positive idle timeout such as 15m"))
	} else if _, err := parseIdleTimeout(idleTimeout); err != nil {
		allErrs = append(allErrs, field.Invalid(field.NewPath("metadata", "annotations").Key(idleTimeoutAnnotation), idleTimeout, err.Error()))
	}
	path := field.NewPath("spec")
	for _, role := range []struct {
		name string
		spec sparkv1alpha1.SparkPodSpec
	}{
		{name: "server", spec: job.Spec.Server.SparkPodSpec},
		{name: "executor", spec: job.Spec.Executor.SparkPodSpec},
	} {
		if role.spec.CoreRequest == nil {
			allErrs = append(allErrs, field.Required(path.Child(role.name, "coreRequest"), "a positive CPU request is required for queue-managed SparkConnect"))
		} else if role.spec.CoreRequest.Sign() <= 0 {
			allErrs = append(allErrs, field.Invalid(path.Child(role.name, "coreRequest"), role.spec.CoreRequest.String(), "must be positive"))
		}
		if !hasExplicitMemoryRequest(job, role.spec, role.name) {
			allErrs = append(allErrs, field.Required(path.Child(role.name, "memory"), "an explicit memory request is required for queue-managed SparkConnect"))
		}
	}
	if value, ok := job.Spec.SparkConf[sparkcommon.SparkDynamicAllocationEnabled]; ok {
		if _, err := strconv.ParseBool(value); err != nil {
			allErrs = append(allErrs, field.Invalid(path.Child("sparkConf").Key(sparkcommon.SparkDynamicAllocationEnabled), value, "must be a boolean"))
		}
	}
	const offHeapEnabledKey = "spark.memory.offHeap.enabled"
	if value, ok := job.Spec.SparkConf[offHeapEnabledKey]; ok {
		if _, err := strconv.ParseBool(value); err != nil {
			allErrs = append(allErrs, field.Invalid(path.Child("sparkConf").Key(offHeapEnabledKey), value, "must be a boolean"))
		}
	}
	if dynamicAllocationEnabled((*sparkv1alpha1.SparkConnect)(job)) {
		if _, err := executorCount((*sparkv1alpha1.SparkConnect)(job)); err != nil {
			maxExecutorsPath := path.Child("dynamicAllocation", "maxExecutors")
			var maxExecutorsValue any
			if job.Spec.DynamicAllocation != nil && job.Spec.DynamicAllocation.Enabled && job.Spec.DynamicAllocation.MaxExecutors != nil {
				maxExecutorsValue = *job.Spec.DynamicAllocation.MaxExecutors
			} else if value, ok := job.Spec.SparkConf[sparkcommon.SparkDynamicAllocationMaxExecutors]; ok && value != "" {
				maxExecutorsPath = path.Child("sparkConf").Key(sparkcommon.SparkDynamicAllocationMaxExecutors)
				maxExecutorsValue = value
			}
			if maxExecutorsValue == nil {
				allErrs = append(allErrs, field.Required(maxExecutorsPath, "dynamic allocation requires a positive maxExecutors bound"))
			} else {
				allErrs = append(allErrs, field.Invalid(maxExecutorsPath, maxExecutorsValue, "must be a positive integer"))
			}
		}
	} else if job.Spec.Executor.Instances == nil {
		allErrs = append(allErrs, field.Required(path.Child("executor", "instances"), "fixed allocation requires executor.instances"))
	} else if *job.Spec.Executor.Instances < 0 {
		allErrs = append(allErrs, field.Invalid(path.Child("executor", "instances"), *job.Spec.Executor.Instances, "must be non-negative"))
	}
	if value, ok := job.Annotations[preemptibleAnnotation]; ok && value != "true" && value != "false" {
		allErrs = append(allErrs, field.Invalid(field.NewPath("metadata", "annotations").Key(preemptibleAnnotation), value, "must be true or false"))
	}
	if job.IsPreemptible() && jobframework.WorkloadPriorityClassName(job.Object()) == "" {
		allErrs = append(allErrs, field.Required(field.NewPath("metadata", "labels").Key("kueue.x-k8s.io/priority-class"), "preemptible SparkConnect must select a Kueue WorkloadPriorityClass"))
	}
	if len(allErrs) == 0 {
		if _, err := buildPodSets((*sparkv1alpha1.SparkConnect)(job)); err != nil {
			allErrs = append(allErrs, field.Invalid(path, nil, err.Error()))
		}
	}
	return allErrs
}

// sameDemand compares quota inputs without comparing placement injected on admission.
func sameDemand(a, b []kueue.PodSet) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i].Name != b[i].Name || a[i].Count != b[i].Count ||
			!equality.Semantic.DeepEqual(resources.PodRequests(&a[i].Template.Spec), resources.PodRequests(&b[i].Template.Spec)) {
			return false
		}
	}
	return true
}

func hasExplicitMemoryRequest(job *SparkConnect, spec sparkv1alpha1.SparkPodSpec, role string) bool {
	if spec.Memory != nil && *spec.Memory != "" {
		return true
	}
	if role == "executor" && job.Spec.SparkConf["spark.executor.memory"] != "" {
		return true
	}
	if spec.Template == nil || len(spec.Template.Spec.Containers) == 0 {
		return false
	}
	containerName := sparkExecutorContainerName
	if role == "server" {
		containerName = sparkDriverContainerName
	}
	for i := range spec.Template.Spec.Containers {
		if spec.Template.Spec.Containers[i].Name == containerName {
			request, ok := spec.Template.Spec.Containers[i].Resources.Requests[corev1.ResourceMemory]
			return ok && request.Sign() > 0
		}
	}
	request, ok := spec.Template.Spec.Containers[0].Resources.Requests[corev1.ResourceMemory]
	return ok && request.Sign() > 0
}
