package kube

import (
	"context"
	"errors"
	"net/url"
	"strings"
	"testing"

	"go.mongodb.org/mongo-driver/v2/bson"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/fake"

	"github.com/openeverest/plugin-migrations/backend/internal/engine"
)

type fakeMongoTargetSession struct {
	ensureUser     string
	ensurePassword string
	droppedUser    string
	ensureErr      error
	dropErr        error
	closed         bool
}

func (s *fakeMongoTargetSession) EnsureUser(_ context.Context, username, password string) error {
	s.ensureUser = username
	s.ensurePassword = password
	return s.ensureErr
}

func (s *fakeMongoTargetSession) DropUser(_ context.Context, username string) error {
	s.droppedUser = username
	return s.dropErr
}

func (s *fakeMongoTargetSession) Close(context.Context) {
	s.closed = true
}

func newMongoTargetUsers(t *testing.T) (*MongoTargetUsers, *fakeMongoTargetSession) {
	t.Helper()
	client := fake.NewSimpleClientset(&corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: "everest-secrets-target", Namespace: "shop"},
		Data: map[string][]byte{
			mongoUserAdminUserKey: []byte("userAdmin"),
			mongoUserAdminPassKey: []byte("secret"),
		},
	})
	session := &fakeMongoTargetSession{}
	manager := NewMongoTargetUsers(client)
	manager.newPassword = func() (string, error) { return "generated-password", nil }
	manager.dial = func(_ context.Context, connection engine.Connection, username, password string) (mongoTargetSession, error) {
		if username != "userAdmin" || password != "secret" {
			t.Fatalf("admin credentials = %q/%q", username, password)
		}
		parsed, err := url.Parse(connection.URI)
		if err != nil || parsed.Host != "target:27017" {
			t.Fatalf("dial connection = %q, err=%v", connection.URI, err)
		}
		return session, nil
	}
	return manager, session
}

func TestMongoTargetUsersProvisionAndCleanup(t *testing.T) {
	manager, session := newMongoTargetUsers(t)
	target := engine.TargetInstance{Provider: "percona-server-mongodb", Namespace: "shop", Name: "target"}
	original := engine.Connection{
		URI:    "mongodb://databaseAdmin:original@target:27017/admin?tls=true",
		CACert: "PEM",
	}

	connection, err := manager.Provision(context.Background(), "mig-ab12cd34", target, original)
	if err != nil {
		t.Fatal(err)
	}
	if session.ensureUser != "oe-migration-mig-ab12cd34" || session.ensurePassword != "generated-password" {
		t.Fatalf("created identity = %q/%q", session.ensureUser, session.ensurePassword)
	}
	parsed, err := url.Parse(connection.URI)
	if err != nil {
		t.Fatal(err)
	}
	password, ok := parsed.User.Password()
	if !ok || parsed.User.Username() != session.ensureUser || password != session.ensurePassword {
		t.Fatalf("worker identity = %q", parsed.User)
	}
	if connection.Username != session.ensureUser || connection.Password != session.ensurePassword {
		t.Fatalf("connection identity fields = %q/%q", connection.Username, connection.Password)
	}
	if connection.CACert != original.CACert || !session.closed {
		t.Fatalf("connection CA/session close = %q/%v", connection.CACert, session.closed)
	}

	session.closed = false
	if err := manager.Cleanup(context.Background(), "mig-ab12cd34", target, connection); err != nil {
		t.Fatal(err)
	}
	if session.droppedUser != session.ensureUser || !session.closed {
		t.Fatalf("cleanup = %q, closed=%v", session.droppedUser, session.closed)
	}
}

func TestMongoTargetUserRoles(t *testing.T) {
	roles := map[string]string{}
	for _, value := range mongoTargetUserRoles {
		role, ok := value.(bson.D)
		if !ok {
			t.Fatalf("role type = %T", value)
		}
		var name, db string
		for _, field := range role {
			switch field.Key {
			case "role":
				name = field.Value.(string)
			case "db":
				db = field.Value.(string)
			}
		}
		roles[name] = db
	}
	want := []string{"restore", "clusterMonitor", "clusterManager", "readWriteAnyDatabase"}
	if len(roles) != len(want) {
		t.Fatalf("roles = %v", roles)
	}
	for _, role := range want {
		if roles[role] != "admin" {
			t.Fatalf("role %q database = %q", role, roles[role])
		}
	}
}

func TestMongoTargetUsersRollsBackFailedURIRewrite(t *testing.T) {
	manager, session := newMongoTargetUsers(t)
	manager.dial = func(context.Context, engine.Connection, string, string) (mongoTargetSession, error) {
		return session, nil
	}
	_, err := manager.Provision(
		context.Background(),
		"mig-ab12cd34",
		engine.TargetInstance{Namespace: "shop", Name: "target"},
		engine.Connection{URI: "not-a-mongodb-uri"},
	)
	if err == nil {
		t.Fatal("expected invalid URI")
	}
	if session.droppedUser != session.ensureUser {
		t.Fatalf("rollback dropped %q, created %q", session.droppedUser, session.ensureUser)
	}
}

func TestMongoTargetUsersRollsBackAmbiguousCreate(t *testing.T) {
	manager, session := newMongoTargetUsers(t)
	session.ensureErr = errors.New("connection lost after command")
	_, err := manager.Provision(
		context.Background(),
		"mig-ab12cd34",
		engine.TargetInstance{Namespace: "shop", Name: "target"},
		engine.Connection{URI: "mongodb://target:27017/admin"},
	)
	if err == nil {
		t.Fatal("expected create error")
	}
	if session.droppedUser != "oe-migration-mig-ab12cd34" {
		t.Fatalf("rollback dropped %q", session.droppedUser)
	}
}

func TestMongoTargetUsersReportsFailedRollback(t *testing.T) {
	manager, session := newMongoTargetUsers(t)
	session.ensureErr = errors.New("connection lost after command")
	session.dropErr = errors.New("rollback timeout")
	_, err := manager.Provision(
		context.Background(),
		"mig-ab12cd34",
		engine.TargetInstance{Namespace: "shop", Name: "target"},
		engine.Connection{URI: "mongodb://target:27017/admin"},
	)
	if err == nil || !strings.Contains(err.Error(), "roll back") {
		t.Fatalf("error = %v", err)
	}
}

func TestMongoTargetUsersSurfacesMissingAdminCredentials(t *testing.T) {
	manager := NewMongoTargetUsers(fake.NewSimpleClientset(&corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: "everest-secrets-target", Namespace: "shop"},
	}))
	manager.dial = func(context.Context, engine.Connection, string, string) (mongoTargetSession, error) {
		return nil, errors.New("must not dial")
	}
	_, err := manager.Provision(
		context.Background(),
		"mig-ab12cd34",
		engine.TargetInstance{Namespace: "shop", Name: "target"},
		engine.Connection{URI: "mongodb://target:27017/admin"},
	)
	if err == nil {
		t.Fatal("expected missing credentials")
	}
}
