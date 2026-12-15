package filenode

import (
	"context"
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"net/url"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

func TestKeylessSignedCallbackUpload(t *testing.T) {
	t.Setenv("AWS_ACCESS_KEY_ID", "synthetic-id")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "synthetic-secret")
	t.Setenv("AWS_SESSION_TOKEN", "synthetic-temporary-session")
	t.Setenv("AWS_ENDPOINT_URL_S3", "")
	t.Setenv("AWS_REGION", "us-east-1")
	t.Setenv("RUNLOOM_STORAGE_IDENTITY_GRANTS", `[{"team":"general","provider":"s3","region":"us-east-1","container":"bucket","basePath":"/team","writable":true}]`)
	c := Connection{ID: "reports", AuthMode: WorkloadIdentity, Provider: "s3", Container: "bucket", Prefix: "team", Region: "us-east-1", Writable: true}
	c, err := c.ForRun(uuid.NewString())
	require.NoError(t, err)
	id := uuid.NewString()
	_, err = SignUpload(t.Context(), c, "other", "", id, "application/pdf", 42, time.Minute)
	require.ErrorIs(t, err, ErrSigning)
	target, err := SignUpload(t.Context(), c, "general", "", id, "application/pdf", 42, time.Minute)
	require.NoError(t, err)
	require.Contains(t, target.URL, "X-Amz-Security-Token=synthetic-temporary-session")
	require.NotContains(t, target.URL, "synthetic-secret")
}

func TestSignedCallbackUploads(t *testing.T) {
	private, err := rsa.GenerateKey(rand.Reader, 2048)
	require.NoError(t, err)
	der, err := x509.MarshalPKCS8PrivateKey(private)
	require.NoError(t, err)
	google, err := json.Marshal(map[string]string{"type": "service_account", "token_uri": googleTokenURL, "client_email": "uploader@example.test", "private_key": string(pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: der}))})
	require.NoError(t, err)
	for provider, secret := range map[string]string{
		"s3":    `{"access_key_id":"test-id","secret_access_key":"test-secret"}`,
		"azure": base64.StdEncoding.EncodeToString(make([]byte, 32)),
		"gcs":   string(google),
	} {
		t.Run(provider, func(t *testing.T) {
			run, id := uuid.NewString(), uuid.NewString()
			c := Connection{ID: "files", Provider: provider, Container: "test-bucket", Secret: "key", Prefix: "base path", Writable: true}
			if provider == "s3" {
				c.Region = "us-east-1"
			}
			if provider == "azure" {
				c.Account = "testaccount"
			}
			c, err := c.ForRun(run)
			require.NoError(t, err)
			dst, err := SignUpload(context.Background(), c, "team", secret, id, "application/pdf", 2000000, 15*time.Minute)
			require.NoError(t, err)
			u, err := url.Parse(dst.URL)
			require.NoError(t, err)
			require.Equal(t, "https", u.Scheme)
			require.Contains(t, u.Path, "/base path/"+run+"/"+StagingPath(id))
			require.NotContains(t, dst.URL, secret)
			require.Equal(t, "application/pdf", dst.Headers["Content-Type"])
			q := u.Query()
			switch provider {
			case "s3":
				require.NotEmpty(t, q.Get("X-Amz-Signature"))
				require.Equal(t, "900", q.Get("X-Amz-Expires"))
				require.Contains(t, q.Get("X-Amz-SignedHeaders"), "content-length")
				require.Contains(t, q.Get("X-Amz-SignedHeaders"), "if-none-match")
				require.Equal(t, "*", dst.Headers["If-None-Match"])
				require.NotContains(t, dst.URL, "checksum-crc")
			case "azure":
				require.Equal(t, "c", q.Get("sp"))
				require.Equal(t, "b", q.Get("sr"))
				require.NotEmpty(t, q.Get("sig"))
				require.Equal(t, "BlockBlob", dst.Headers["x-ms-blob-type"])
			case "gcs":
				require.Equal(t, "900", q.Get("X-Goog-Expires"))
				require.Len(t, q.Get("X-Goog-Signature"), 512)
				require.Contains(t, q.Get("X-Goog-SignedHeaders"), "x-goog-if-generation-match")
			}
			c.Writable = false
			_, err = SignUpload(context.Background(), c, "team", secret, id, "application/pdf", 10, time.Minute)
			require.ErrorIs(t, err, ErrSigning)
		})
	}
}
