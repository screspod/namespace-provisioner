/*
Copyright 2026.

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

package controller

import (
	"context"
	"fmt"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	platformv1alpha1 "github.com/screspod/namespace-provisioner/api/v1alpha1"
)

const tenantFinalizer = "platform.screspod.io/finalizer"

// TenantReconciler reconciles a Tenant object.
type TenantReconciler struct {
	client.Client
	Scheme *runtime.Scheme
}

// +kubebuilder:rbac:groups=platform.screspod.io,resources=tenants,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=platform.screspod.io,resources=tenants/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=platform.screspod.io,resources=tenants/finalizers,verbs=update
// +kubebuilder:rbac:groups="",resources=namespaces,verbs=get;list;watch;create;update;patch;delete

// Reconcile moves the current cluster state closer to the desired state for the given Tenant.
func (r *TenantReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	log := logf.FromContext(ctx)

	tenant := &platformv1alpha1.Tenant{}
	if err := r.Get(ctx, req.NamespacedName, tenant); err != nil {
		if apierrors.IsNotFound(err) {
			return ctrl.Result{}, nil
		}
		return ctrl.Result{}, fmt.Errorf("failed to get Tenant: %w", err)
	}

	// Handle deletion.
	if !tenant.DeletionTimestamp.IsZero() {
		return ctrl.Result{}, r.handleDeletion(ctx, tenant)
	}

	// Ensure finalizer is registered.
	if !controllerutil.ContainsFinalizer(tenant, tenantFinalizer) {
		controllerutil.AddFinalizer(tenant, tenantFinalizer)
		if err := r.Update(ctx, tenant); err != nil {
			return ctrl.Result{}, fmt.Errorf("failed to add finalizer: %w", err)
		}
		return ctrl.Result{}, nil
	}

	if err := r.reconcileNamespace(ctx, tenant); err != nil {
		return ctrl.Result{}, err
	}

	log.Info("reconciled Tenant", "tenant", tenant.Name, "team", tenant.Spec.Team)
	return ctrl.Result{}, nil
}

// handleDeletion deletes the tenant namespace and removes the finalizer.
//
// Finalizer risks: if this function panics, returns a non-retryable error, or the controller
// is permanently unavailable, the Tenant CR will be stuck in a terminating state indefinitely.
// The finalizer can be force-removed via kubectl patch, but that bypasses cleanup entirely
// and will orphan the namespace.
//
// Namespace orphaning: without this finalizer, deleting the Tenant CR would cause Kubernetes
// to remove it from etcd immediately. The controller would never observe the deletion event
// and the namespace would persist in the cluster with no owning CR — invisible to the operator
// and requiring manual cleanup.
//
// Why not owner references: owner references work for namespaced resources that share the same
// namespace as their owner. This operator is cluster-scoped and the namespace it creates is also
// cluster-scoped. Kubernetes does not garbage collect across cluster-scoped objects in a
// predictable way for this topology, making owner references unreliable here. The finalizer
// pattern gives explicit, auditable control over the deletion sequence.
func (r *TenantReconciler) handleDeletion(ctx context.Context, tenant *platformv1alpha1.Tenant) error {
	log := logf.FromContext(ctx)

	if controllerutil.ContainsFinalizer(tenant, tenantFinalizer) {
		ns := &corev1.Namespace{}
		err := r.Get(ctx, types.NamespacedName{Name: tenant.Spec.Team}, ns)
		if err != nil && !apierrors.IsNotFound(err) {
			return fmt.Errorf("failed to get namespace %q during deletion: %w", tenant.Spec.Team, err)
		}

		if err == nil {
			if err := r.Delete(ctx, ns); err != nil && !apierrors.IsNotFound(err) {
				return fmt.Errorf("failed to delete namespace %q: %w", tenant.Spec.Team, err)
			}
			log.Info("deleted namespace", "namespace", tenant.Spec.Team)
		}

		controllerutil.RemoveFinalizer(tenant, tenantFinalizer)
		if err := r.Update(ctx, tenant); err != nil {
			return fmt.Errorf("failed to remove finalizer: %w", err)
		}
	}

	return nil
}

// reconcileNamespace ensures a namespace named after the tenant's team exists.
func (r *TenantReconciler) reconcileNamespace(ctx context.Context, tenant *platformv1alpha1.Tenant) error {
	ns := &corev1.Namespace{}
	err := r.Get(ctx, types.NamespacedName{Name: tenant.Spec.Team}, ns)
	if err == nil {
		// Namespace already exists; nothing to do.
		return nil
	}
	if !apierrors.IsNotFound(err) {
		return fmt.Errorf("failed to get namespace %q: %w", tenant.Spec.Team, err)
	}

	desired := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{
			Name: tenant.Spec.Team,
			Labels: map[string]string{
				"app.kubernetes.io/managed-by": "namespace-provisioner",
				"platform.screspod.io/tenant":  tenant.Name,
				"platform.screspod.io/team":    tenant.Spec.Team,
			},
		},
	}

	if err := r.Create(ctx, desired); err != nil {
		return fmt.Errorf("failed to create namespace %q: %w", tenant.Spec.Team, err)
	}

	logf.FromContext(ctx).Info("created namespace", "namespace", tenant.Spec.Team)
	return nil
}

// SetupWithManager sets up the controller with the Manager.
func (r *TenantReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		For(&platformv1alpha1.Tenant{}).
		Named("tenant").
		Complete(r)
}
