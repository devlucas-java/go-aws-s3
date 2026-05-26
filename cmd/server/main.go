package main

import (
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/aws/aws-sdk-go/aws"
	"github.com/aws/aws-sdk-go/aws/credentials"
	"github.com/aws/aws-sdk-go/aws/session"
	"github.com/aws/aws-sdk-go/service/s3"
)

const (
	defaultRegion   = "us-east-1"
	defaultEndpoint = "http://localhost:9000"
	defaultBucket   = "go-aws-s3"
	tmpDir          = "./tmp"
	maxWorkers      = 5
)

type config struct {
	region    string
	endpoint  string
	accessKey string
	secretKey string
	bucket    string
}

type s3ClientWrapper struct {
	client *s3.S3
	bucket string
}

func main() {
	cfg := config{
		region:    defaultRegion,
		endpoint:  defaultEndpoint,
		accessKey: "minioadmin",
		secretKey: "minioadmin",
		bucket:    defaultBucket,
	}

	client, err := newS3Client(cfg)
	if err != nil {
		fmt.Fprintf(os.Stderr, "failed to create S3 client: %v\n", err)
		os.Exit(1)
	}

	files, err := listFiles(tmpDir)
	if err != nil {
		fmt.Fprintf(os.Stderr, "failed to read directory %s: %v\n", tmpDir, err)
		os.Exit(1)
	}

	if len(files) == 0 {
		fmt.Fprintf(os.Stderr, "no files found in %s\n", tmpDir)
		return
	}

	s3Wrapper := s3ClientWrapper{client: client, bucket: cfg.bucket}

	if err := s3Wrapper.ensureBucket(); err != nil {
		fmt.Fprintf(os.Stderr, "failed to create or access bucket %s: %v\n", cfg.bucket, err)
		os.Exit(1)
	}

	errs := uploadFiles(&s3Wrapper, files)
	if len(errs) > 0 {
		fmt.Fprintf(os.Stderr, "completed with %d upload error(s):\n", len(errs))
		for _, uploadErr := range errs {
			fmt.Fprintf(os.Stderr, " - %v\n", uploadErr)
		}
	}

	objects, err := s3Wrapper.listObjects()
	if err != nil {
		fmt.Fprintf(os.Stderr, "failed to list bucket %s: %v\n", cfg.bucket, err)
		os.Exit(1)
	}

	for _, object := range objects {
		fmt.Printf("object key: %s, size: %d, last modified: %s\n",
			aws.StringValue(object.Key),
			aws.Int64Value(object.Size),
			aws.TimeValue(object.LastModified).Format(time.RFC3339),
		)
	}
}

func newS3Client(cfg config) (*s3.S3, error) {
	sess, err := session.NewSession(&aws.Config{
		Region:           aws.String(cfg.region),
		Endpoint:         aws.String(cfg.endpoint),
		S3ForcePathStyle: aws.Bool(true),
		Credentials: credentials.NewStaticCredentials(
			cfg.accessKey,
			cfg.secretKey,
			"",
		),
	})
	if err != nil {
		return nil, err
	}

	return s3.New(sess), nil
}

func listFiles(dir string) ([]string, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}

	var files []string
	for _, entry := range entries {
		if entry.Type().IsRegular() {
			files = append(files, entry.Name())
		}
	}

	return files, nil
}

func (w *s3ClientWrapper) ensureBucket() error {
	if bucketExists(w.client, w.bucket) {
		return nil
	}
	return createBucket(w.client, w.bucket)
}

func uploadFiles(w *s3ClientWrapper, files []string) []error {
	var wg sync.WaitGroup
	sem := make(chan struct{}, maxWorkers)
	errCh := make(chan error, len(files))

	for _, fileName := range files {
		wg.Add(1)
		sem <- struct{}{}

		go func(name string) {
			defer wg.Done()
			defer func() { <-sem }()

			if err := w.uploadFile(name); err != nil {
				errCh <- fmt.Errorf("%s: %w", name, err)
				return
			}

			fmt.Printf("successfully uploaded %s to bucket %s\n", name, w.bucket)
		}(fileName)
	}

	wg.Wait()
	close(errCh)

	var errs []error
	for err := range errCh {
		errs = append(errs, err)
	}

	return errs
}

func (w *s3ClientWrapper) uploadFile(fileName string) error {
	path := filepath.Join(tmpDir, fileName)
	file, err := os.Open(path)
	if err != nil {
		return err
	}
	defer file.Close()

	_, err = w.client.PutObject(&s3.PutObjectInput{
		Bucket: aws.String(w.bucket),
		Key:    aws.String(fileName),
		Body:   file,
	})

	return err
}

func bucketExists(client *s3.S3, bucketName string) bool {
	_, err := client.HeadBucket(&s3.HeadBucketInput{Bucket: aws.String(bucketName)})
	return err == nil
}

func createBucket(client *s3.S3, bucketName string) error {
	_, err := client.CreateBucket(&s3.CreateBucketInput{Bucket: aws.String(bucketName)})
	return err
}

func (w *s3ClientWrapper) listObjects() ([]*s3.Object, error) {
	var objects []*s3.Object

	err := w.client.ListObjectsV2Pages(
		&s3.ListObjectsV2Input{Bucket: aws.String(w.bucket)},
		func(page *s3.ListObjectsV2Output, lastPage bool) bool {
			objects = append(objects, page.Contents...)
			return !lastPage
		},
	)

	if err != nil {
		return nil, err
	}

	return objects, nil
}
