package filenode

import (
	"context"
	"errors"
	"net/url"
	"path"
	"strconv"
	"strings"
	"time"

	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob"
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob/sas"
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob/service"
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/google/uuid"
)

// UploadTarget is returned once to the uploader. Never persist or audit it.
type UploadTarget struct {
	URL     string            `json:"upload_url"`
	Headers map[string]string `json:"headers"`
}

var ErrSigning = errors.New("direct uploads unavailable for this connection")

// Only the random staging key can be delegated. The final path is never signed.
func StagingPath(id string) string { return ".runloom-uploads/" + id + ".part" }

func SignUpload(ctx context.Context, c Connection, team, secret, id, contentType string, size int64, ttl time.Duration) (UploadTarget, error) {
	var out UploadTarget
	uid, err := uuid.Parse(id)
	if err != nil || uid.String() != id || !c.Writable || c.Validate() != nil || c.AuthorizeIdentity(team) != nil || size <= 0 || ttl < time.Second || ttl > time.Hour {
		return out, ErrSigning
	}
	key := path.Join(c.Prefix, StagingPath(id))
	out.Headers = map[string]string{"Content-Type": contentType}
	switch c.Provider {
	case "s3":
		client, err := amazonClient(ctx, c, secret)
		if err != nil {
			return UploadTarget{}, ErrSigning
		}
		signer := s3.NewPresignClient(client, func(o *s3.PresignOptions) {
			o.Expires = ttl
			o.ClientOptions = append(o.ClientOptions, func(opts *s3.Options) { opts.RequestChecksumCalculation = aws.RequestChecksumCalculationWhenRequired })
		})
		req, err := signer.PresignPutObject(ctx, &s3.PutObjectInput{Bucket: &c.Container, Key: &key, ContentType: &contentType, ContentLength: &size, IfNoneMatch: aws.String("*")})
		if err != nil || !strings.HasPrefix(req.URL, "https://") {
			return UploadTarget{}, ErrSigning
		}
		out.URL = req.URL
		for name, values := range req.SignedHeader {
			if !strings.EqualFold(name, "host") && !strings.EqualFold(name, "content-length") {
				out.Headers[name] = strings.Join(values, ",")
			}
		}
	case "azure":
		now := time.Now().UTC().Truncate(time.Second)
		v := sas.BlobSignatureValues{Protocol: sas.ProtocolHTTPS, Permissions: "c", ExpiryTime: now.Add(ttl), ContainerName: c.Container, BlobName: key}
		var q sas.QueryParameters
		if c.AuthMode == WorkloadIdentity {
			client, e := azureClient(c, secret)
			if e != nil {
				return UploadTarget{}, ErrSigning
			}
			start, end := now.Add(-5*time.Minute).Format(time.RFC3339), v.ExpiryTime.Format(time.RFC3339)
			delegation, e := client.ServiceClient().GetUserDelegationCredential(ctx, service.KeyInfo{Start: &start, Expiry: &end}, nil)
			if e != nil {
				return UploadTarget{}, ErrSigning
			}
			q, err = v.SignWithUserDelegation(delegation)
		} else {
			cred, e := azblob.NewSharedKeyCredential(c.Account, secret)
			if e != nil {
				return UploadTarget{}, ErrSigning
			}
			q, err = v.SignWithSharedKey(cred)
		}
		if err != nil {
			return UploadTarget{}, ErrSigning
		}
		endpoint := url.URL{Scheme: "https", Host: c.Account + ".blob.core.windows.net", Path: "/" + c.Container + "/" + key, RawQuery: q.Encode()}
		out.URL = endpoint.String()
		out.Headers["x-ms-blob-type"] = "BlockBlob"
		out.Headers["If-None-Match"] = "*"
	case "gcs":
		out.URL, err = googlePutURL(ctx, c, secret, key, contentType, strconv.FormatInt(size, 10), ttl)
		if err != nil {
			return UploadTarget{}, ErrSigning
		}
		out.Headers["x-goog-if-generation-match"] = "0"
	default:
		return UploadTarget{}, ErrSigning
	}
	return out, nil
}
