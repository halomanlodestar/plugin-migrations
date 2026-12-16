package kube

import (
	"context"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/base64"
	"errors"
	"fmt"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"

	"github.com/openeverest/plugin-migrations/backend/internal/engine"
	"github.com/openeverest/plugin-migrations/backend/internal/engine/pcsm"
)

const (
	mongoUserAdminUserKey = "MONGODB_USER_ADMIN_USER"
	mongoUserAdminPassKey = "MONGODB_USER_ADMIN_PASSWORD"
	mongoConnectTimeout   = 15 * time.Second
	mongoUserExistsCode   = 51003
	mongoUserNotFoundCode = 11
)

var mongoTargetUserRoles = bson.A{
	bson.D{{Key: "role", Value: "restore"}, {Key: "db", Value: "admin"}},
	bson.D{{Key: "role", Value: "clusterMonitor"}, {Key: "db", Value: "admin"}},
	bson.D{{Key: "role", Value: "clusterManager"}, {Key: "db", Value: "admin"}},
	bson.D{{Key: "role", Value: "readWriteAnyDatabase"}, {Key: "db", Value: "admin"}},
}

type mongoTargetSession interface {
	EnsureUser(ctx context.Context, username, password string) error
	DropUser(ctx context.Context, username string) error
	Close(ctx context.Context)
}

type mongoTargetDialer func(
	ctx context.Context,
	connection engine.Connection,
	adminUsername string,
	adminPassword string,
) (mongoTargetSession, error)

// MongoTargetUsers provisions the least-privileged target identity PCSM needs.
// It uses the PSMDB operator's userAdmin credential but never exposes it to the
// migration worker or the caller.
type MongoTargetUsers struct {
	kube        kubernetes.Interface
	dial        mongoTargetDialer
	newPassword func() (string, error)
}

func NewMongoTargetUsers(client kubernetes.Interface) *MongoTargetUsers {
	return &MongoTargetUsers{
		kube:        client,
		dial:        dialMongoTarget,
		newPassword: randomMongoPassword,
	}
}

func (m *MongoTargetUsers) Provision(
	ctx context.Context,
	migrationID string,
	target engine.TargetInstance,
	connection engine.Connection,
) (engine.Connection, error) {
	adminUsername, adminPassword, err := m.adminCredentials(ctx, target)
	if err != nil {
		return engine.Connection{}, err
	}
	session, err := m.dial(ctx, connection, adminUsername, adminPassword)
	if err != nil {
		return engine.Connection{}, fmt.Errorf("connect to MongoDB target for migration identity: %w", err)
	}
	defer session.Close(context.WithoutCancel(ctx))

	password, err := m.newPassword()
	if err != nil {
		return engine.Connection{}, fmt.Errorf("generate MongoDB migration identity password: %w", err)
	}
	username := mongoMigrationUsername(migrationID)
	if err := session.EnsureUser(ctx, username, password); err != nil {
		if cleanupErr := session.DropUser(context.WithoutCancel(ctx), username); cleanupErr != nil {
			return engine.Connection{}, errors.Join(
				fmt.Errorf("create MongoDB migration identity: %w", err),
				fmt.Errorf("roll back MongoDB migration identity: %w", cleanupErr),
			)
		}
		return engine.Connection{}, fmt.Errorf("create MongoDB migration identity: %w", err)
	}
	uri, err := pcsm.ReplaceMongoCredentials(connection.URI, username, password)
	if err != nil {
		_ = session.DropUser(context.WithoutCancel(ctx), username)
		return engine.Connection{}, err
	}
	connection.URI = uri
	connection.Username = username
	connection.Password = password
	return connection, nil
}

func (m *MongoTargetUsers) Cleanup(
	ctx context.Context,
	migrationID string,
	target engine.TargetInstance,
	connection engine.Connection,
) error {
	adminUsername, adminPassword, err := m.adminCredentials(ctx, target)
	if err != nil {
		return err
	}
	session, err := m.dial(ctx, connection, adminUsername, adminPassword)
	if err != nil {
		return fmt.Errorf("connect to MongoDB target for migration identity cleanup: %w", err)
	}
	defer session.Close(context.WithoutCancel(ctx))
	if err := session.DropUser(ctx, mongoMigrationUsername(migrationID)); err != nil {
		return fmt.Errorf("drop MongoDB migration identity: %w", err)
	}
	return nil
}

func (m *MongoTargetUsers) adminCredentials(ctx context.Context, target engine.TargetInstance) (string, string, error) {
	secret, err := m.kube.CoreV1().Secrets(target.Namespace).Get(
		ctx,
		"everest-secrets-"+target.Name,
		metav1.GetOptions{},
	)
	if err != nil {
		return "", "", fmt.Errorf("read MongoDB target user administration credentials: %w", err)
	}
	username := string(secret.Data[mongoUserAdminUserKey])
	password := string(secret.Data[mongoUserAdminPassKey])
	if username == "" || password == "" {
		return "", "", fmt.Errorf("MongoDB target user administration credentials are incomplete")
	}
	return username, password, nil
}

func mongoMigrationUsername(migrationID string) string {
	return "oe-migration-" + migrationID
}

func randomMongoPassword() (string, error) {
	data := make([]byte, 32)
	if _, err := rand.Read(data); err != nil {
		return "", err
	}
	return base64.RawURLEncoding.EncodeToString(data), nil
}

type driverMongoTargetSession struct {
	client *mongo.Client
}

func dialMongoTarget(
	_ context.Context,
	connection engine.Connection,
	adminUsername string,
	adminPassword string,
) (mongoTargetSession, error) {
	uri, err := pcsm.ReplaceMongoCredentials(connection.URI, adminUsername, adminPassword)
	if err != nil {
		return nil, err
	}
	opts := options.Client().
		ApplyURI(uri).
		SetConnectTimeout(mongoConnectTimeout).
		SetServerSelectionTimeout(mongoConnectTimeout).
		SetAppName("openeverest-plugin-migrations")
	if connection.CACert != "" {
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM([]byte(connection.CACert)) {
			return nil, errors.New("invalid MongoDB target CA certificate")
		}
		opts.SetTLSConfig(&tls.Config{MinVersion: tls.VersionTLS12, RootCAs: pool})
	}
	client, err := mongo.Connect(opts)
	if err != nil {
		return nil, err
	}
	return &driverMongoTargetSession{client: client}, nil
}

func (s *driverMongoTargetSession) EnsureUser(ctx context.Context, username, password string) error {
	command := bson.D{
		{Key: "createUser", Value: username},
		{Key: "pwd", Value: password},
		{Key: "roles", Value: mongoTargetUserRoles},
	}
	err := s.client.Database("admin").RunCommand(ctx, command).Err()
	var commandErr mongo.CommandError
	if !errors.As(err, &commandErr) || commandErr.Code != mongoUserExistsCode {
		return err
	}
	return s.client.Database("admin").RunCommand(ctx, bson.D{
		{Key: "updateUser", Value: username},
		{Key: "pwd", Value: password},
		{Key: "roles", Value: mongoTargetUserRoles},
	}).Err()
}

func (s *driverMongoTargetSession) DropUser(ctx context.Context, username string) error {
	err := s.client.Database("admin").RunCommand(ctx, bson.D{{Key: "dropUser", Value: username}}).Err()
	var commandErr mongo.CommandError
	if errors.As(err, &commandErr) && commandErr.Code == mongoUserNotFoundCode {
		return nil
	}
	return err
}

func (s *driverMongoTargetSession) Close(ctx context.Context) {
	_ = s.client.Disconnect(ctx)
}
