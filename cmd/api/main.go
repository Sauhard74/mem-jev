package main

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/sauhard74/mem-jev/internal/api"
	"github.com/sauhard74/mem-jev/internal/archive"
	"github.com/sauhard74/mem-jev/internal/buildinfo"
	"github.com/sauhard74/mem-jev/internal/config"
	"github.com/sauhard74/mem-jev/internal/credit"
	"github.com/sauhard74/mem-jev/internal/domain"
	"github.com/sauhard74/mem-jev/internal/embedding"
	"github.com/sauhard74/mem-jev/internal/ingest"
	"github.com/sauhard74/mem-jev/internal/jev"
	"github.com/sauhard74/mem-jev/internal/lifecycle"
	"github.com/sauhard74/mem-jev/internal/observability"
	"github.com/sauhard74/mem-jev/internal/outcome"
	"github.com/sauhard74/mem-jev/internal/planning"
	"github.com/sauhard74/mem-jev/internal/retrieval"
	"github.com/sauhard74/mem-jev/internal/security"
	"github.com/sauhard74/mem-jev/internal/selection"
	"github.com/sauhard74/mem-jev/internal/store"
	storememory "github.com/sauhard74/mem-jev/internal/store/memory"
	storesurreal "github.com/sauhard74/mem-jev/internal/store/surreal"
	surrealdb "github.com/surrealdb/surrealdb.go"
	"golang.org/x/time/rate"
)

func main() {
	if len(os.Args) == 2 && os.Args[1] == "healthcheck" {
		os.Exit(healthcheck())
	}
	os.Exit(run())
}

func healthcheck() int {
	address := os.Getenv("MEMJEV_LISTEN_ADDR")
	if address == "" {
		address = ":8080"
	}
	if strings.HasPrefix(address, ":") {
		address = "127.0.0.1" + address
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://"+address+"/memjev.v1.HealthService/Check", bytes.NewBufferString("{}"))
	if err != nil {
		return 1
	}
	request.Header.Set("Content-Type", "application/json")
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		return 1
	}
	var body struct {
		Status string `json:"status"`
	}
	decodeErr := json.NewDecoder(response.Body).Decode(&body)
	closeErr := response.Body.Close()
	if response.StatusCode != http.StatusOK || decodeErr != nil || closeErr != nil || body.Status != "STATUS_SERVING" {
		return 1
	}
	return 0
}

func run() int {
	logger := observability.NewJSONLogger(os.Stdout)
	configuration, err := config.Load()
	if err != nil {
		logger.Error("configuration rejected", "error", err)
		return 1
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	shutdownTelemetry, err := observability.Setup(ctx, observability.TelemetryConfig{
		Endpoint: configuration.OTLPEndpoint, ServiceName: "memjev-api",
		ServiceVersion: configuration.Build.Version, Environment: configuration.Environment,
	})
	if err != nil {
		logger.Error("telemetry startup failed", "error", err)
		return 1
	}
	resolver, err := security.NewReloadingCredentialResolver(configuration.CredentialsFile)
	if err != nil {
		logger.Error("credential configuration rejected", "error", err)
		return shutdownAndCode(logger, shutdownTelemetry, configuration.ShutdownTimeout, 1)
	}
	// New people (scripts/add-person.sh) take effect without a restart.
	go resolver.Watch(ctx, 2*time.Second, logger)

	deps, err := buildAdapters(ctx, configuration)
	if err != nil {
		logger.Error("dependency startup failed", "error", err)
		return shutdownAndCode(logger, shutdownTelemetry, configuration.ShutdownTimeout, 1)
	}
	if deps.close != nil {
		defer deps.close()
	}
	ingestService := ingest.NewService(deps.archives, deps.ingest, ingest.DefaultPolicy())
	creditRules, err := credit.NewRuleManifest("outcome-credit.v1", 30*time.Second)
	if err != nil {
		return shutdownAndCode(logger, shutdownTelemetry, configuration.ShutdownTimeout, 1)
	}
	outcomeService := outcome.NewService(deps.outcomes, outcome.DefaultPolicy(), outcome.Attribution{Selections: deps.selections, Rules: creditRules, Quarantine: deps.quarantine, Trust: deps.trust, RequireTrust: configuration.RequireTrustForPromotion})
	info := buildinfo.Info{Version: configuration.Build.Version, Commit: configuration.Build.Commit, BuiltAt: configuration.Build.BuiltAt}
	server := &http.Server{
		Addr:              configuration.ListenAddress,
		Handler:           api.NewHandler(api.Dependencies{Ingest: ingestService, Outcome: outcomeService, Retrieval: deps.retrieval, Procedures: deps.procedures, ToolContracts: deps.contracts, RetrievalPolicyVersion: configuration.Retrieval.PolicyVersion, Authenticator: security.NewBearerAuthenticator(resolver), BuildInfo: info, Readiness: deps.readiness, Timeout: configuration.RequestTimeout, Logger: logger}),
		ReadHeaderTimeout: configuration.RequestTimeout,
		ReadTimeout:       configuration.RequestTimeout,
		WriteTimeout:      configuration.RequestTimeout + time.Second,
		IdleTimeout:       60 * time.Second,
	}
	serveErrors := make(chan error, 1)
	go func() {
		logger.Info("API listening", "address", configuration.ListenAddress, "version", info.Version)
		serveErrors <- server.ListenAndServe()
	}()

	exitCode := 0
	select {
	case serveErr := <-serveErrors:
		if !errors.Is(serveErr, http.ErrServerClosed) {
			logger.Error("API server failed", "error", serveErr)
			exitCode = 1
		}
	case <-ctx.Done():
		shutdownCtx, cancel := context.WithTimeout(context.Background(), configuration.ShutdownTimeout)
		if shutdownErr := server.Shutdown(shutdownCtx); shutdownErr != nil {
			logger.Error("forced API shutdown", "error", shutdownErr)
			exitCode = 1
		}
		cancel()
	}
	return shutdownAndCode(logger, shutdownTelemetry, configuration.ShutdownTimeout, exitCode)
}

type adapters struct {
	archives   archive.Store
	ingest     store.IngestRepository
	outcomes   store.OutcomeRepository
	selections selection.Repository
	retrieval  *retrieval.Service
	procedures lifecycle.Describer
	trust      outcome.TraceTrustReader
	quarantine outcome.Quarantiner
	contracts  api.ToolContractRegistrar
	readiness  func(context.Context) error
	close      func()
}

func buildAdapters(ctx context.Context, configuration config.Config) (adapters, error) {
	if configuration.AdapterMode == "memory" {
		repository := storememory.NewIngestRepository()
		selections, err := storememory.NewSelectionRepository(selection.RetentionPolicy{TTL: configuration.Retrieval.Retention})
		return adapters{archives: archive.NewMemoryStore(), ingest: repository, outcomes: repository, selections: selections, readiness: func(context.Context) error { return nil }}, err
	}
	db, err := storesurreal.Open(ctx, storesurreal.Config{
		Endpoint: configuration.Surreal.Endpoint, Namespace: configuration.Surreal.Namespace, Database: configuration.Surreal.Database,
		Username: configuration.Surreal.Username, Password: configuration.Surreal.Password, AuthScope: storesurreal.AuthScope(configuration.Surreal.AuthScope),
	})
	if err != nil {
		return adapters{}, err
	}
	closeDB := func() { _ = db.Close(context.Background()) }
	if err := storesurreal.NewMigrator(db).Apply(ctx); err != nil {
		closeDB()
		return adapters{}, err
	}
	awsConfig, err := awsconfig.LoadDefaultConfig(ctx, awsconfig.WithRegion(configuration.Archive.Region))
	if err != nil {
		closeDB()
		return adapters{}, fmt.Errorf("load archive client configuration: %w", err)
	}
	s3Client := s3.NewFromConfig(awsConfig, func(options *s3.Options) {
		if configuration.Archive.Endpoint != "" {
			options.BaseEndpoint = aws.String(configuration.Archive.Endpoint)
			options.UsePathStyle = true
		}
	})
	encryption := types.ServerSideEncryptionAes256
	if configuration.Archive.SSE == "aws:kms" {
		encryption = types.ServerSideEncryptionAwsKms
	}
	archiveStore, err := archive.NewS3Store(s3Client, archive.S3Config{
		Bucket: configuration.Archive.Bucket, ServerSideEncryption: encryption, KMSKeyID: configuration.Archive.KMSKeyID,
	})
	if err != nil {
		closeDB()
		return adapters{}, err
	}
	selectionRepository, err := storesurreal.NewSelectionRepository(db, selection.RetentionPolicy{TTL: configuration.Retrieval.Retention})
	if err != nil {
		closeDB()
		return adapters{}, err
	}
	retrievalService, closeJev, err := buildRetrievalService(ctx, db, selectionRepository, configuration.Retrieval, configuration.Jev, configuration.Environment)
	if err != nil {
		closeDB()
		return adapters{}, err
	}
	readiness := func(ctx context.Context) error {
		if _, err := surrealdb.Query[any](ctx, db, "INFO FOR DB", nil); err != nil {
			return err
		}
		_, err := s3Client.HeadBucket(ctx, &s3.HeadBucketInput{Bucket: aws.String(configuration.Archive.Bucket)})
		return err
	}
	closeDependencies := func() {
		closeJev()
		closeDB()
	}
	return adapters{
		archives: archiveStore, ingest: storesurreal.NewIngestRepository(db), outcomes: storesurreal.NewOutcomeRepository(db), selections: selectionRepository,
		retrieval: retrievalService, procedures: storesurreal.NewLifecycleRepository(db), trust: storesurreal.NewOutcomeRepository(db), quarantine: storesurreal.NewLifecycleRepository(db), contracts: storesurreal.NewToolContractRepository(db), readiness: readiness, close: closeDependencies,
	}, nil
}

func buildRetrievalService(ctx context.Context, db *surrealdb.DB, selectionRepository selection.Repository, configuration config.RetrievalConfig, jevConfiguration config.JevConfig, environment string) (*retrieval.Service, func(), error) {
	key, err := base64.StdEncoding.DecodeString(configuration.QueryKeyBase64)
	if err != nil || len(key) != 32 {
		return nil, nil, fmt.Errorf("retrieval encryption configuration is invalid")
	}
	cipher, err := retrieval.NewAESGCMEnvelopeCipher(configuration.QueryKeyID, key)
	if err != nil {
		return nil, nil, err
	}
	manifestRepository, err := storesurreal.NewRetrievalManifestRepository(db)
	if err != nil {
		return nil, nil, err
	}
	channels, required, err := buildRetrievalChannels(db, configuration, environment)
	if err != nil {
		return nil, nil, err
	}
	projectionRepository := storesurreal.NewProjectionRepository(db)
	planIssuer, err := planning.NewDeterministicIssuer(selectionRepository)
	if err != nil {
		return nil, nil, err
	}
	semanticJudge, closeJev, err := buildJevJudge(ctx, db, jevConfiguration)
	if err != nil {
		return nil, nil, err
	}
	runRepository := storesurreal.NewRetrievalRunRepository(db)
	var bootstrap func(context.Context, domain.TenantID)
	if configuration.AutoActivateServing {
		bootstrap, err = buildServingBootstrap(runRepository, channels, configuration.DefaultResidencyRegions, semanticJudge != nil, observability.NewJSONLogger(os.Stdout))
		if err != nil {
			closeJev()
			return nil, nil, err
		}
	}
	service, err := retrieval.NewService(runRepository, projectionRepository, manifestRepository, nil, cipher, retrieval.RandomRunIDSource{}, retrieval.ServiceConfig{
		Channels: channels, RequiredChannels: required, ChannelTimeout: configuration.ChannelTimeout, Retention: configuration.Retention,
		MinimumScore: configuration.MinimumScore, MaximumSelections: configuration.MaximumSelections, SemanticJudge: semanticJudge,
		ServingBootstrap: bootstrap, Steps: storesurreal.NewStepRepository(db), UnpromotedPlans: configuration.UnpromotedPlans,
	}, planIssuer)
	if err != nil {
		closeJev()
		return nil, nil, err
	}
	return service, closeJev, nil
}

// buildServingBootstrap returns a hook that activates the default serving
// configuration for each tenant on its first recall. It checks the database
// once per tenant per process after a success, so steady-state recall pays
// nothing. Failures are logged and retried on the next recall.
func buildServingBootstrap(repository *storesurreal.RetrievalRunRepository, channels []retrieval.Channel, regions []string, semantic bool, logger *slog.Logger) (func(context.Context, domain.TenantID), error) {
	// Procedures promoted by the default lifecycle policy stay eligible.
	promotion, err := lifecycle.DefaultPolicy()
	if err != nil {
		return nil, err
	}
	defaults, err := retrieval.BuildDefaultServing(retrieval.DefaultServingInput{AllowedResidencyRegions: regions, Semantic: semantic, PromotionPolicies: []string{promotion.ID}})
	if err != nil {
		return nil, err
	}
	indexes := make([]retrieval.SnapshotIndex, len(channels))
	for position, channel := range channels {
		indexes[position] = retrieval.SnapshotIndex{Channel: channel.Name(), ManifestID: channel.ManifestID(), Approximate: channel.Approximate()}
	}
	var (
		mutex sync.Mutex
		ready = make(map[domain.TenantID]struct{})
	)
	return func(ctx context.Context, tenantID domain.TenantID) {
		mutex.Lock()
		defer mutex.Unlock()
		if _, done := ready[tenantID]; done {
			return
		}
		activated, ensureErr := repository.EnsureDefaultServing(ctx, tenantID, defaults, indexes)
		if errors.Is(ensureErr, retrieval.ErrNothingLearned) {
			return // nothing to serve yet; check again on the next recall
		}
		if ensureErr != nil {
			logger.Warn("default serving activation failed", "error", ensureErr)
			return
		}
		if activated {
			logger.Info("activated default serving configuration", "ranker_manifest_id", defaults.Ranker.ID, "policy_manifest_id", defaults.Policy.ID)
		}
		ready[tenantID] = struct{}{}
	}, nil
}

func buildJevJudge(ctx context.Context, db *surrealdb.DB, configuration config.JevConfig) (retrieval.SemanticJudge, func(), error) {
	if !configuration.Enabled {
		return nil, func() {}, nil
	}
	rubric, err := jev.DefaultRubricV1(configuration.Model)
	if err != nil {
		return nil, nil, err
	}
	secret, err := jev.NewFileSecret(configuration.APIKeyFile, 64<<10)
	if err != nil {
		return nil, nil, err
	}
	if _, err = secret.Token(); err != nil {
		return nil, nil, err
	}
	dialer := &net.Dialer{Timeout: 5 * time.Second, KeepAlive: 30 * time.Second}
	transport := &http.Transport{
		Proxy: nil, DialContext: dialer.DialContext, ForceAttemptHTTP2: true,
		MaxIdleConns: configuration.MaximumConcurrent * 2, MaxIdleConnsPerHost: configuration.MaximumConcurrent,
		MaxConnsPerHost: configuration.MaximumConcurrent, IdleConnTimeout: 90 * time.Second, TLSHandshakeTimeout: 5 * time.Second,
		ResponseHeaderTimeout: configuration.Timeout, ExpectContinueTimeout: time.Second,
		TLSClientConfig: &tls.Config{MinVersion: tls.VersionTLS12},
	}
	httpClient := &http.Client{Transport: transport}
	provider, err := jev.NewClient(jev.ClientConfig{Endpoint: configuration.Endpoint, AllowedHost: configuration.AllowedHost, Model: configuration.Model, Rubric: rubric, Secret: secret, HTTPClient: httpClient, Timeout: configuration.Timeout, MaximumRequestBytes: configuration.MaximumRequestBytes, MaximumResponseBytes: configuration.MaximumResponseBytes})
	if err != nil {
		transport.CloseIdleConnections()
		return nil, nil, err
	}
	repository := storesurreal.NewJevRepository(db)
	if err = repository.EnsureRubric(ctx, rubric); err != nil {
		transport.CloseIdleConnections()
		return nil, nil, err
	}
	judgments, err := jev.NewService(jev.ServiceConfig{Evaluator: provider, Repository: repository, Rubric: rubric, Limits: jev.ServiceLimits{
		ReuseDuration: configuration.ReuseDuration, MinimumRemaining: configuration.MinimumRemaining, MaximumConcurrent: configuration.MaximumConcurrent,
		GlobalTokenRate: rate.Limit(configuration.GlobalTokenRate), GlobalTokenBurst: configuration.GlobalTokenBurst,
		TenantTokenRate: rate.Limit(configuration.TenantTokenRate), TenantTokenBurst: configuration.TenantTokenBurst,
		MaximumTenantLimiters: configuration.MaximumTenantLimiters, CircuitFailureThreshold: configuration.CircuitFailureThreshold, CircuitOpenDuration: configuration.CircuitOpenDuration,
	}})
	if err != nil {
		transport.CloseIdleConnections()
		return nil, nil, err
	}
	judge, err := retrieval.NewJevSemanticJudge(judgments, rubric, jev.AdmissionPolicy{MaximumCandidates: configuration.MaximumCandidates, AmbiguityScoreDistance: configuration.AmbiguityScoreDistance})
	if err != nil {
		transport.CloseIdleConnections()
		return nil, nil, err
	}
	return judge, transport.CloseIdleConnections, nil
}

func buildRetrievalChannels(db *surrealdb.DB, configuration config.RetrievalConfig, environment string) ([]retrieval.Channel, []retrieval.ChannelName, error) {
	channelSpecs := []struct {
		name       retrieval.ChannelName
		manifestID string
	}{{retrieval.ChannelExact, configuration.ExactManifestID}, {retrieval.ChannelLexical, configuration.LexicalManifestID}, {retrieval.ChannelFacet, configuration.FacetManifestID}, {retrieval.ChannelGraph, configuration.GraphManifestID}}
	channels := make([]retrieval.Channel, 0, len(channelSpecs)+1)
	required := make([]retrieval.ChannelName, 0, len(channelSpecs))
	for _, spec := range channelSpecs {
		channel, channelErr := storesurreal.NewRetrievalChannel(db, spec.name, spec.manifestID)
		if channelErr != nil {
			return nil, nil, channelErr
		}
		channels = append(channels, channel)
		required = append(required, spec.name)
	}
	if configuration.VectorEnabled() {
		manifest, generation, vectorErr := loadVectorRuntimeConfig(configuration.VectorConfigFile)
		if vectorErr != nil {
			return nil, nil, vectorErr
		}
		token, tokenErr := loadProviderToken(configuration.EmbeddingProviderTokenFile)
		if tokenErr != nil {
			return nil, nil, tokenErr
		}
		provider, providerErr := embedding.NewHTTPProvider(configuration.EmbeddingProviderEndpoint, token, environment == "development")
		if providerErr != nil {
			return nil, nil, providerErr
		}
		embeddingStore, storeErr := storesurreal.NewEmbeddingStore(db)
		if storeErr != nil {
			return nil, nil, storeErr
		}
		embeddingService, serviceErr := embedding.NewService(provider, embeddingStore)
		if serviceErr != nil {
			return nil, nil, serviceErr
		}
		vectorChannel, channelErr := storesurreal.NewVectorChannel(db, manifest, generation, embeddingService)
		if channelErr != nil {
			return nil, nil, channelErr
		}
		channels = append(channels, vectorChannel)
	}
	return channels, required, nil
}

func shutdownAndCode(logger *slog.Logger, shutdown observability.Shutdown, timeout time.Duration, code int) int {
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	if err := shutdown(ctx); err != nil {
		logger.Error("telemetry shutdown failed", "error", err)
		return 1
	}
	return code
}
