/*
Copyright 2025 The KCP Authors.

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

package syncmanager

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"

	"go.uber.org/zap"

	controllersync "github.com/kcp-dev/api-syncagent/internal/controller/sync"
	"github.com/kcp-dev/api-syncagent/internal/controllerutil"
	"github.com/kcp-dev/api-syncagent/internal/controllerutil/predicate"
	"github.com/kcp-dev/api-syncagent/internal/discovery"
	"github.com/kcp-dev/api-syncagent/internal/kcp"
	syncagentv1alpha1 "github.com/kcp-dev/api-syncagent/sdk/apis/syncagent/v1alpha1"

	mcmanager "sigs.k8s.io/multicluster-runtime/pkg/manager"

	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/util/sets"
	"k8s.io/client-go/tools/record"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	ctrlruntimeclient "sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/manager"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
)

const (
	ControllerName = "syncagent-syncmanager"

	// numSyncWorkers is the number of concurrent workers within each sync controller.
	numSyncWorkers = 4
)

type ClusterProviderFunc func() []string

type Reconciler struct {
	// choose to break good practice of never storing a context in a struct,
	// and instead opt to use the app's root context for the dynamically
	// started clusters, so when the Sync Agent shuts down, their shutdown is
	// also triggered.
	ctx context.Context

	localManager    manager.Manager
	log             *zap.SugaredLogger
	recorder        record.EventRecorder
	discoveryClient *discovery.Client
	prFilter        labels.Selector
	stateNamespace  string
	agentName       string

	// A multi-cluster Manager representing the virtual workspace cluster; this manager will
	// not handle the individual controllers' lifecycle, because their lifecycle depends on
	// PublishedResources, not the set of workspaces/clusters in the APIExport's virtual workspace.
	// This manager is stopped and recreated whenever the APIExport's URL changes.
	vwManager mcmanager.Manager

	dmcm *kcp.DynamicMultiClusterManager

	syncCancelsLock sync.RWMutex
	// A map of sync controllers, one for each PublishedResource, using their
	// UIDs and resourceVersion as the map keys; using the version ensures that
	// when a PR changes, the old controller is orphaned and will be shut down.
	syncCancels map[string]context.CancelCauseFunc
}

// Add creates a new controller and adds it to the given manager.
func Add(
	ctx context.Context,
	localManager manager.Manager,
	dmcm *kcp.DynamicMultiClusterManager,
	log *zap.SugaredLogger,
	prFilter labels.Selector,
	stateNamespace string,
	agentName string,
) error {
	discoveryClient, err := discovery.NewClient(localManager.GetConfig())
	if err != nil {
		return fmt.Errorf("failed to create discovery client: %w", err)
	}

	reconciler := &Reconciler{
		ctx:             ctx,
		localManager:    localManager,
		dmcm:            dmcm,
		log:             log,
		recorder:        localManager.GetEventRecorderFor(ControllerName),
		discoveryClient: discoveryClient,
		prFilter:        prFilter,
		stateNamespace:  stateNamespace,
		agentName:       agentName,
		syncCancelsLock: sync.RWMutex{},
		syncCancels:     map[string]context.CancelCauseFunc{},
	}

	bldr := builder.ControllerManagedBy(localManager).
		Named(ControllerName).
		WithOptions(controller.Options{
			// this controller is meant to control others, so we only want 1 thread
			MaxConcurrentReconciles: 1,
		}).
		Watches(
			&syncagentv1alpha1.PublishedResource{},
			controllerutil.EnqueueConst[ctrlruntimeclient.Object]("dummy"),
			builder.WithPredicates(predicate.ByLabels(prFilter)),
		)

	_, err = bldr.Build(reconciler)

	return err
}

func (r *Reconciler) Reconcile(ctx context.Context, req reconcile.Request) (reconcile.Result, error) {
	log := r.log.Named(ControllerName)
	log.Debug("Processing")

	err := r.reconcile(ctx, log)

	return reconcile.Result{}, err
}

func (r *Reconciler) reconcile(ctx context.Context, log *zap.SugaredLogger) error {
	// find all PublishedResources
	pubResList := &syncagentv1alpha1.PublishedResourceList{}
	if err := r.localManager.GetClient().List(ctx, pubResList, &ctrlruntimeclient.ListOptions{
		LabelSelector: r.prFilter,
	}); err != nil {
		return fmt.Errorf("failed to list PublishedResources: %w", err)
	}

	// Filter out those that have not been processed into APIResourceSchemas yet; starting
	// sync controllers too early, before the schemes are available, will make the watches
	// not work properly.
	// Also remove those PRs that have sync disabled.
	pubResources := slices.DeleteFunc(pubResList.Items, func(pr syncagentv1alpha1.PublishedResource) bool {
		return pr.Status.ResourceSchemaName == "" || !isSyncEnabled(&pr)
	})

	// make sure that for every PublishedResource, a matching sync controller exists
	if err := r.ensureSyncControllers(ctx, log, pubResources); err != nil {
		return fmt.Errorf("failed to ensure sync controllers: %w", err)
	}

	return nil
}

func getPublishedResourceKey(pr *syncagentv1alpha1.PublishedResource) string {
	return fmt.Sprintf("%s-%s", pr.UID, pr.ResourceVersion)
}

func isSyncEnabled(pr *syncagentv1alpha1.PublishedResource) bool {
	return pr.Spec.Synchronization == nil || pr.Spec.Synchronization.Enabled
}

func (r *Reconciler) ensureSyncControllers(ctx context.Context, log *zap.SugaredLogger, publishedResources []syncagentv1alpha1.PublishedResource) error {
	requiredWorkers := sets.New[string]()
	for _, pr := range publishedResources {
		requiredWorkers.Insert(getPublishedResourceKey(&pr))
	}

	// stop controllers that are no longer needed
	for key, cancel := range r.syncCancels {
		if requiredWorkers.Has(key) {
			continue
		}

		log.Infow("Stopping sync controller…", "prkey", key)

		cancel(errors.New("controller is no longer needed"))
		delete(r.syncCancels, key)
	}

	// start missing controllers
	for _, pubRes := range publishedResources {
		if pubRes.Status.ResourceSchemaName == "" {
			// not ready yet
			continue
		}

		key := getPublishedResourceKey(&pubRes)

		// controller already exists
		if _, exists := r.syncCancels[key]; exists {
			continue
		}

		prlog := log.With("prkey", key, "name", pubRes.Name)

		// Use the global app context so this provider is independent of the reconcile
		// context, which might get cancelled right after Reconcile() is done.
		ctrlCtx, ctrlCancel := context.WithCancelCause(r.ctx)

		prlog.Info("Creating new sync controller…")

		// create the sync controller;
		// use the reconciler's log without any additional reconciling context
		syncController, err := controllersync.Create(
			// This can be the reconciling context, as it's only used to find the target CRD during setup;
			// this context *must not* be stored in the sync controller!
			ctx,
			r.localManager,
			r.vwManager,
			&pubRes,
			r.discoveryClient,
			r.stateNamespace,
			r.agentName,
			r.log,
			numSyncWorkers,
		)
		if err != nil {
			ctrlCancel(errors.New("failed to create sync controller"))
			return fmt.Errorf("failed to create sync controller: %w", err)
		}

		r.syncCancels[key] = ctrlCancel

		// time to start the controller; this will spawn a new goroutine if
		// successful; the new controller will be pre-seeded with all knonwn
		// (engaged) clusters by the DMCM.
		if err = r.dmcm.StartController(ctrlCtx, log.With("prkey", key), syncController); err != nil {
			ctrlCancel(errors.New("failed to start sync controller"))
			return fmt.Errorf("failed to start sync controller: %w", err)
		}
	}

	return nil
}
