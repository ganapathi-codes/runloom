package filenode

import (
	"bytes"
	"context"
	"crypto"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"crypto/x509"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"cloud.google.com/go/compute/metadata"
	"golang.org/x/oauth2/google"
)

// GCS XML API V4 signing uses the same service account as storage operations.
// Workload identity signs remotely via IAM Credentials without an exported key.
func googlePutURL(ctx context.Context, c Connection, secret, key, typ, length string, ttl time.Duration) (string, error) {
	var email string
	var sign func([]byte) ([]byte, error)
	if c.AuthMode == WorkloadIdentity {
		var err error
		email, err = metadata.EmailWithContext(ctx, "default")
		if err != nil || !strings.HasSuffix(email, ".gserviceaccount.com") {
			return "", ErrSigning
		}
		sign = func(data []byte) ([]byte, error) {
			client, err := google.DefaultClient(ctx, "https://www.googleapis.com/auth/cloud-platform")
			if err != nil {
				return nil, err
			}
			body, _ := json.Marshal(map[string][]byte{"payload": data})
			endpoint := "https://iamcredentials.googleapis.com/v1/projects/-/serviceAccounts/" + url.PathEscape(email) + ":signBlob"
			req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(body))
			if err != nil {
				return nil, err
			}
			req.Header.Set("Content-Type", "application/json")
			res, err := client.Do(req)
			if err != nil {
				return nil, err
			}
			defer res.Body.Close()
			var result struct {
				SignedBlob string `json:"signedBlob"`
			}
			if res.StatusCode != 200 || json.NewDecoder(io.LimitReader(res.Body, 16384)).Decode(&result) != nil || result.SignedBlob == "" {
				return nil, ErrSigning
			}
			return base64.StdEncoding.DecodeString(result.SignedBlob)
		}
	} else {
		cfg, err := google.JWTConfigFromJSON([]byte(secret))
		if err != nil || cfg.Email == "" || cfg.TokenURL != googleTokenURL {
			return "", ErrSigning
		}
		email = cfg.Email
		block, _ := pem.Decode(cfg.PrivateKey)
		if block == nil {
			return "", ErrSigning
		}
		pk, err := x509.ParsePKCS8PrivateKey(block.Bytes)
		priv, ok := pk.(*rsa.PrivateKey)
		if err != nil || !ok {
			priv, err = x509.ParsePKCS1PrivateKey(block.Bytes)
			if err != nil {
				return "", ErrSigning
			}
		}
		sign = func(data []byte) ([]byte, error) {
			sum := sha256.Sum256(data)
			return rsa.SignPKCS1v15(rand.Reader, priv, crypto.SHA256, sum[:])
		}
	}
	now := time.Now().UTC()
	stamp := now.Format("20060102T150405Z")
	scope := stamp[:8] + "/auto/storage/goog4_request"
	const signed = "content-length;content-type;host;x-goog-if-generation-match"
	params := url.Values{"X-Goog-Algorithm": {"GOOG4-RSA-SHA256"}, "X-Goog-Credential": {email + "/" + scope}, "X-Goog-Date": {stamp}, "X-Goog-Expires": {strconv.Itoa(int(ttl.Seconds()))}, "X-Goog-SignedHeaders": {signed}}
	segments := strings.Split(c.Container+"/"+key, "/")
	for i, s := range segments {
		segments[i] = strings.ReplaceAll(url.QueryEscape(s), "+", "%20")
	}
	uri := "/" + strings.Join(segments, "/")
	headers := "content-length:" + length + "\ncontent-type:" + typ + "\nhost:storage.googleapis.com\nx-goog-if-generation-match:0\n"
	canonical := strings.Join([]string{"PUT", uri, params.Encode(), headers, signed, "UNSIGNED-PAYLOAD"}, "\n")
	message := fmt.Sprintf("GOOG4-RSA-SHA256\n%s\n%s\n%x", stamp, scope, sha256.Sum256([]byte(canonical)))
	signature, err := sign([]byte(message))
	if err != nil {
		return "", err
	}
	return googleStorageURL + uri + "?" + params.Encode() + "&X-Goog-Signature=" + hex.EncodeToString(signature), nil
}
