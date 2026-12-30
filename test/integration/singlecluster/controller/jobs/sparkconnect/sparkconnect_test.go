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
	"bytes"
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	spark "github.com/kubeflow/spark-operator/v2/api/v1alpha1"
	admissionv1 "k8s.io/api/admissionregistration/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/apimachinery/pkg/util/yaml"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/utils/clock"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/envtest"
	"sigs.k8s.io/controller-runtime/pkg/metrics/server"
	"sigs.k8s.io/controller-runtime/pkg/webhook"

	kueue "sigs.k8s.io/kueue/apis/kueue/v1beta2"
	qcache "sigs.k8s.io/kueue/pkg/cache/queue"
	schdcache "sigs.k8s.io/kueue/pkg/cache/scheduler"
	"sigs.k8s.io/kueue/pkg/controller/constants"
	"sigs.k8s.io/kueue/pkg/controller/jobframework"
	_ "sigs.k8s.io/kueue/pkg/controller/jobs/pod"
	podconstants "sigs.k8s.io/kueue/pkg/controller/jobs/pod/constants"
	integration "sigs.k8s.io/kueue/pkg/controller/jobs/sparkconnect"
	"sigs.k8s.io/kueue/pkg/features"
	utilpod "sigs.k8s.io/kueue/pkg/util/pod"
	utiltesting "sigs.k8s.io/kueue/pkg/util/testing"
	"sigs.k8s.io/kueue/pkg/workload"
)

// TestSparkConnectAdmissionLifecycle runs C2 and the generic Pod webhook
// against an API server. The test publishes the C1 status and creates the Pods
// C1 and Spark would create, so it needs neither a Spark image nor a cluster.
func TestSparkConnectAdmissionLifecycle(t *testing.T) {
	ctx, log := utiltesting.ContextWithLog(t)
	features.SetFeatureGateDuringTest(t, features.SparkConnectIntegration, true)
	root := filepath.Join("..", "..", "..", "..", "..", "..")
	sparkCRD := os.Getenv("SPARKCONNECT_CRD_PATH")
	if sparkCRD == "" {
		sparkCRD = filepath.Join(root, "dep-crds", "spark-operator-crds", "sparkoperator.k8s.io_sparkconnects.yaml")
	}
	sparkCRDContents, err := os.ReadFile(sparkCRD)
	must(t, err)
	activityContract := bytes.Contains(sparkCRDContents, []byte("sessionActivityReporterTime:"))
	opts := sparkConnectWebhooks(t, filepath.Join(root, "config", "components", "webhook", "manifests.yaml"))
	env := &envtest.Environment{
		CRDDirectoryPaths: []string{
			filepath.Join(root, "config", "components", "crd", "bases", "kueue.x-k8s.io_workloads.yaml"), sparkCRD,
		},
		ErrorIfCRDPathMissing: true,
		WebhookInstallOptions: opts,
	}
	cfg, err := env.Start()
	must(t, err)
	t.Cleanup(func() { must(t, env.Stop()) })
	scheme := runtime.NewScheme()
	must(t, clientgoscheme.AddToScheme(scheme))
	must(t, kueue.AddToScheme(scheme))
	must(t, spark.AddToScheme(scheme))
	mgr, err := ctrl.NewManager(cfg, ctrl.Options{Scheme: scheme, Metrics: server.Options{BindAddress: "0"}, WebhookServer: webhook.NewServer(webhook.Options{
		Host: env.WebhookInstallOptions.LocalServingHost, Port: env.WebhookInstallOptions.LocalServingPort, CertDir: env.WebhookInstallOptions.LocalServingCertDir,
	})})
	must(t, err)
	cCache := schdcache.New(mgr.GetClient())
	jobOpts := []jobframework.Option{
		jobframework.WithEnabledFrameworks([]string{integration.FrameworkName, "pod"}),
		jobframework.WithQueues(qcache.NewManagerForUnitTests(mgr.GetClient(), cCache)),
		jobframework.WithCache(cCache),
	}
	must(t, jobframework.SetupIndexes(ctx, mgr.GetFieldIndexer(), jobOpts...))
	must(t, jobframework.SetupControllers(ctx, mgr, log, jobOpts...))
	managerCtx, cancel := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() { done <- mgr.Start(managerCtx) }()
	t.Cleanup(func() {
		cancel()
		select {
		case err := <-done:
			must(t, err)
		case <-time.After(10 * time.Second):
			t.Error("manager did not stop")
		}
	})
	eventually(t, ctx, func() (bool, error) {
		select {
		case err := <-done:
			done <- err
			return false, errors.Join(errors.New("manager exited before serving webhooks"), err)
		default:
			return mgr.GetWebhookServer().StartedChecker()(nil) == nil, nil
		}
	})
	cl, err := client.New(cfg, client.Options{Scheme: scheme})
	must(t, err)
	ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "sparkconnect-test"}}
	must(t, cl.Create(ctx, ns))
	conn := &spark.SparkConnect{
		ObjectMeta: metav1.ObjectMeta{Name: "connect", Namespace: ns.Name, Labels: map[string]string{constants.QueueLabel: "spark"},
			Annotations: map[string]string{"kueue.x-k8s.io/spark-connect-idle-timeout": "15m"}},
		Spec: spark.SparkConnectSpec{SparkVersion: "4.0.1", Server: spark.ServerSpec{SparkPodSpec: spark.SparkPodSpec{
			CoreRequest: ptr.To(resource.MustParse("500m")), Memory: ptr.To("1g"),
		}}, Executor: spark.ExecutorSpec{SparkPodSpec: spark.SparkPodSpec{CoreRequest: ptr.To(resource.MustParse("1")), Memory: ptr.To("1g")}, Instances: ptr.To[int32](2)}},
	}
	invalid := conn.DeepCopy()
	invalid.Name = "unbounded"
	invalid.Spec.DynamicAllocation = &spark.DynamicAllocation{Enabled: true}
	if err := cl.Create(ctx, invalid); err == nil || !strings.Contains(err.Error(), "maxExecutors") {
		t.Fatalf("invalid SparkConnect should be rejected for maxExecutors, got %v", err)
	}
	must(t, cl.Create(ctx, conn))
	key := client.ObjectKeyFromObject(conn)
	if !ptr.Deref(conn.Spec.Suspend, false) {
		t.Fatal("create webhook did not suspend queue-managed SparkConnect")
	}
	unsuspended := conn.DeepCopy()
	unsuspended.Spec.Suspend = ptr.To(false)
	if err := cl.Update(ctx, unsuspended); err == nil || !strings.Contains(err.Error(), "active admission") {
		t.Fatalf("start before admission should be rejected, got %v", err)
	}
	conn.Status.State = spark.SparkConnectStateSuspended
	must(t, cl.Status().Update(ctx, conn))

	wl := &kueue.Workload{}
	wlKey := client.ObjectKey{Namespace: ns.Name, Name: integration.GetWorkloadNameForSparkConnect(conn.Name, conn.UID)}
	eventually(t, ctx, func() (bool, error) {
		err := cl.Get(ctx, wlKey, wl)
		return err == nil, client.IgnoreNotFound(err)
	})
	if !metav1.IsControlledBy(wl, conn) || len(wl.Spec.PodSets) != 2 || wl.Spec.PodSets[0].Count != 1 || wl.Spec.PodSets[1].Count != 2 {
		t.Fatalf("unexpected initial parent Workload: %+v", wl.Spec)
	}

	// Simulate scheduler admission and let the real generic job controller start C2.
	admission := &kueue.Admission{ClusterQueue: "spark", PodSetAssignments: []kueue.PodSetAssignment{
		{Name: "server", Count: ptr.To[int32](1)}, {Name: "executor", Count: ptr.To[int32](2)},
	}}
	workload.SetQuotaReservation(wl, admission, clock.RealClock{})
	workload.SyncAdmittedCondition(wl, time.Now())
	must(t, cl.Status().Update(ctx, wl))
	eventually(t, ctx, func() (bool, error) {
		err := cl.Get(ctx, key, conn)
		return err == nil && !ptr.Deref(conn.Spec.Suspend, true), err
	})

	makePod := func(name string, template *corev1.PodTemplateSpec, owner metav1.OwnerReference) *corev1.Pod {
		pod := &corev1.Pod{ObjectMeta: *template.ObjectMeta.DeepCopy(), Spec: *template.Spec.DeepCopy()}
		pod.Name, pod.Namespace = name, conn.Namespace
		pod.Labels["sparkoperator.k8s.io/connect-name"] = conn.Name
		pod.OwnerReferences = []metav1.OwnerReference{owner}
		pod.Spec.Containers = []corev1.Container{{Name: "spark", Image: "example.test/spark:4.0.1"}}
		return pod
	}
	owner := *metav1.NewControllerRef(conn, spark.GroupVersion.WithKind("SparkConnect"))
	driver := makePod(conn.Name+"-server", conn.Spec.Server.Template, owner)
	must(t, cl.Create(ctx, driver))
	exec := makePod(conn.Name+"-exec-1", conn.Spec.Executor.Template, metav1.OwnerReference{APIVersion: "v1", Kind: "Pod", Name: driver.Name, UID: driver.UID})
	must(t, cl.Create(ctx, exec))
	for _, pod := range []*corev1.Pod{driver, exec} {
		if !utilpod.HasGate(pod, podconstants.SchedulingGateName) {
			t.Errorf("%s did not receive the generic webhook scheduling gate", pod.Name)
		}
		podKey := client.ObjectKeyFromObject(pod)
		eventually(t, ctx, func() (bool, error) {
			err := cl.Get(ctx, podKey, pod)
			return err == nil && !utilpod.HasGate(pod, podconstants.SchedulingGateName), err
		})
	}
	// Give the generic Pod reconciler time to observe the Pods after ungating.
	until := time.Now().Add(time.Second)
	eventually(t, ctx, func() (bool, error) {
		var workloads kueue.WorkloadList
		if err := cl.List(ctx, &workloads, client.InNamespace(ns.Name)); err != nil {
			return false, err
		}
		if len(workloads.Items) != 1 || workloads.Items[0].UID != wl.UID {
			return false, errors.New("expected exactly one parent Workload after both Pods were ungated")
		}
		return time.Now().After(until), nil
	})

	// With the RHAIGW-751 CRD, drive automatic suspension via C1's published
	// status and heartbeat. Older CRDs still exercise teardown and resume.
	must(t, cl.Get(ctx, key, conn))
	const idleMarker = "kueue.x-k8s.io/spark-connect-idle-suspended"
	if activityContract {
		now := time.Now().UTC()
		readySince := now.Add(-20 * time.Minute).Format(time.RFC3339)
		driver.Annotations["sparkoperator.k8s.io/session-activity-reporter"] = now.Format(time.RFC3339)
		must(t, cl.Update(ctx, driver))
		driver.Status.Conditions = []corev1.PodCondition{{
			Type: corev1.PodReady, Status: corev1.ConditionTrue, LastTransitionTime: metav1.NewTime(now.Add(-20 * time.Minute)),
		}}
		must(t, cl.Status().Update(ctx, driver))
		raw := &unstructured.Unstructured{}
		raw.SetGroupVersionKind(spark.GroupVersion.WithKind("SparkConnect"))
		must(t, cl.Get(ctx, key, raw))
		must(t, unstructured.SetNestedMap(raw.Object, map[string]any{
			"state": "Ready", "server": map[string]any{"podName": driver.Name},
			"sessionActivityServerPodUID": string(driver.UID), "sessionActivityReporterTime": now.Format(time.RFC3339),
			"conditions": []any{
				map[string]any{"type": "ServerPodReady", "status": "True", "reason": "ServerPodReady", "message": "Ready", "lastTransitionTime": readySince},
				map[string]any{"type": "SessionActivityReporting", "status": "Unknown", "reason": "AwaitingFirstObservation", "message": "No RPC yet", "lastTransitionTime": readySince},
			},
		}, "status"))
		must(t, cl.Status().Update(ctx, raw))
		eventually(t, ctx, func() (bool, error) {
			err := cl.Get(ctx, key, conn)
			return err == nil && ptr.Deref(conn.Spec.Suspend, false) && conn.Annotations[idleMarker] == "true", err
		})
		t.Log("C2 automatically requested idle suspension using the RHAIGW-751 status")
	} else {
		conn.Status.State = spark.SparkConnectStateReady
		must(t, cl.Status().Update(ctx, conn))
		conn.Annotations[idleMarker] = "true"
		conn.Spec.Suspend = ptr.To(true)
		must(t, cl.Update(ctx, conn))
	}
	conn.Status.State = spark.SparkConnectStateSuspending
	must(t, cl.Status().Update(ctx, conn))
	must(t, cl.Get(ctx, wlKey, wl))
	if !workload.IsActive(wl) || !workload.HasQuotaReservation(wl) {
		t.Fatal("the parent reservation must survive the start of teardown")
	}

	must(t, cl.Delete(ctx, exec))
	must(t, cl.Delete(ctx, driver))
	conn.Status.State = spark.SparkConnectStateSuspended
	must(t, cl.Status().Update(ctx, conn))
	eventually(t, ctx, func() (bool, error) {
		err := cl.Get(ctx, wlKey, wl)
		return err == nil && !workload.IsActive(wl), err
	})
	must(t, cl.Get(ctx, key, conn))
	if !ptr.Deref(conn.Spec.Suspend, false) {
		t.Fatal("SparkConnect restarted on its old admission")
	}
	premature := conn.DeepCopy()
	delete(premature.Annotations, idleMarker)
	if err := cl.Update(ctx, premature); err == nil || !strings.Contains(err.Error(), "quota release") {
		t.Fatalf("resume before quota release should be rejected, got %v", err)
	}

	// The Workload controller marks inactive Workloads as evicted. C2
	// clears the reservation when it observes eviction and C1 teardown.
	workload.SetEvictedCondition(wl, time.Now(), kueue.WorkloadDeactivated, "idle suspend")
	must(t, cl.Status().Update(ctx, wl))
	eventually(t, ctx, func() (bool, error) {
		err := cl.Get(ctx, wlKey, wl)
		return err == nil && !workload.HasQuotaReservation(wl), err
	})
	must(t, cl.Get(ctx, key, conn))
	delete(conn.Annotations, idleMarker)
	must(t, cl.Update(ctx, conn))
	eventually(t, ctx, func() (bool, error) {
		err := cl.Get(ctx, wlKey, wl)
		return err == nil && workload.IsActive(wl), err
	})
	must(t, cl.Get(ctx, key, conn))
	if !ptr.Deref(conn.Spec.Suspend, false) {
		t.Fatal("reactivated SparkConnect before its fresh admission")
	}
	workload.SetQuotaReservation(wl, admission, clock.RealClock{})
	workload.SyncAdmittedCondition(wl, time.Now())
	must(t, cl.Status().Update(ctx, wl))
	eventually(t, ctx, func() (bool, error) {
		err := cl.Get(ctx, key, conn)
		return err == nil && !ptr.Deref(conn.Spec.Suspend, true), err
	})
}

func sparkConnectWebhooks(t *testing.T, path string) envtest.WebhookInstallOptions {
	t.Helper()
	file, err := os.Open(path)
	must(t, err)
	defer file.Close()
	dec := yaml.NewYAMLOrJSONDecoder(file, 4096)
	var opts envtest.WebhookInstallOptions
	for {
		var raw runtime.RawExtension
		err := dec.Decode(&raw)
		if errors.Is(err, io.EOF) {
			break
		}
		must(t, err)
		if len(raw.Raw) == 0 {
			continue
		}
		var meta metav1.TypeMeta
		must(t, yaml.Unmarshal(raw.Raw, &meta))
		switch meta.Kind {
		case "MutatingWebhookConfiguration":
			config := &admissionv1.MutatingWebhookConfiguration{}
			must(t, yaml.Unmarshal(raw.Raw, config))
			config.Webhooks = slices.DeleteFunc(config.Webhooks, func(w admissionv1.MutatingWebhook) bool {
				return w.Name != "msparkconnect.kb.io" && w.Name != "mpod.kb.io"
			})
			opts.MutatingWebhooks = append(opts.MutatingWebhooks, config)
		case "ValidatingWebhookConfiguration":
			config := &admissionv1.ValidatingWebhookConfiguration{}
			must(t, yaml.Unmarshal(raw.Raw, config))
			config.Webhooks = slices.DeleteFunc(config.Webhooks, func(w admissionv1.ValidatingWebhook) bool {
				return w.Name != "vsparkconnect.kb.io" && w.Name != "vpod.kb.io"
			})
			opts.ValidatingWebhooks = append(opts.ValidatingWebhooks, config)
		}
	}
	return opts
}

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func eventually(t *testing.T, ctx context.Context, fn func() (bool, error)) {
	t.Helper()
	must(t, wait.PollUntilContextTimeout(ctx, 50*time.Millisecond, 15*time.Second, true, func(context.Context) (bool, error) { return fn() }))
}
