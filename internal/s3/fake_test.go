package s3

import (
	"encoding/xml"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

// fakeS3 是一个最小但真实的 S3 兼容服务端。
//
// 存在的意义：S3 驱动的协议细节（分页令牌、批量删除的逐键结果、
// Range 语义、路径式寻址）都只能在与真实协议交互时验证，
// 单测桩代码会把这些易错点全部跳过。
//
// 故意把单页大小设得很小（fakePageSize），以强制 SDK 走多页流程，
// 覆盖 DeletePrefix 跨页累计与分批删除的逻辑。
type fakeS3 struct {
	mu      sync.Mutex
	objects map[string][]byte
	modTime map[string]time.Time

	// requests 记录收到的请求，便于断言驱动确实下推了 Range 等参数。
	requests []recordedRequest

	// headBucketStatus 覆盖 HeadBucket 的响应状态；0 表示按桶存在返回 200。
	// 服务端对「桶不存在」未必回 404（AWS 是 404，S3 兼容服务端可能用 403），
	// 需要能把这个行为固化进测试。注意 HEAD 响应没有响应体（net/http 会丢弃），
	// 因此服务端错误码只能由状态行推导——这正是驱动必须看状态码的原因。
	headBucketStatus int

	// forceStatus 非 0 时让非 HeadBucket 请求直接返回指定状态码与错误码，用于测试错误分类。
	forceStatus int
	forceCode   string

	// uploadPartDelay / inFlightUploadParts / maxUploadParts 用于测试并发分片上传。
	uploadPartDelay     time.Duration
	inFlightUploadParts int
	maxUploadParts      int

	pagesServed int

	uploads map[string]*fakeUpload
	nextID  int
}

type fakeUpload struct {
	key   string
	parts map[int][]byte
}

const fakePageSize = 2

type recordedRequest struct {
	method string
	path   string
	query  string
	rangeH string
}

func newFakeS3() *fakeS3 {
	return &fakeS3{
		objects: make(map[string][]byte),
		modTime: make(map[string]time.Time),
		uploads: make(map[string]*fakeUpload),
	}
}

func (f *fakeS3) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	defer f.mu.Unlock()

	f.requests = append(f.requests, recordedRequest{
		method: r.Method,
		path:   r.URL.Path,
		query:  r.URL.RawQuery,
		rangeH: r.Header.Get("Range"),
	})

	// 路径式寻址：/bucket/key...
	trimmed := strings.TrimPrefix(r.URL.Path, "/")
	bucket, key, hasKey := strings.Cut(trimmed, "/")
	if bucket == "" {
		writeS3Error(w, http.StatusBadRequest, "InvalidRequest", "missing bucket")
		return
	}

	query := r.URL.Query()

	switch {
	case r.Method == http.MethodHead && !hasKey:
		// HeadBucket：默认桶存在即 200；headBucketStatus 非 0 时模拟
		// 「桶不存在」的服务端行为（如部分兼容服务端的 403）。
		if f.headBucketStatus != 0 {
			writeS3Error(w, f.headBucketStatus, http.StatusText(f.headBucketStatus), "head bucket failed")
			return
		}
		w.WriteHeader(http.StatusOK)

	case f.forceStatus != 0:
		code := f.forceCode
		if code == "" {
			code = http.StatusText(f.forceStatus)
		}
		writeS3Error(w, f.forceStatus, code, "forced error")

	case r.Method == http.MethodPost && query.Has("delete"):
		f.handleMultiDelete(w, r)

	case r.Method == http.MethodPost && hasKey && query.Has("uploads"):
		f.handleInitiateMultipart(w, bucket, key)

	case r.Method == http.MethodPut && hasKey && query.Get("uploadId") != "":
		delay := f.uploadPartDelay
		if delay > 0 {
			f.inFlightUploadParts++
			if f.inFlightUploadParts > f.maxUploadParts {
				f.maxUploadParts = f.inFlightUploadParts
			}
			f.mu.Unlock()
			time.Sleep(delay)
			f.mu.Lock()
			f.inFlightUploadParts--
		}
		f.handleUploadPart(w, r, key, query)

	case r.Method == http.MethodGet && hasKey && query.Get("uploadId") != "":
		f.handleListParts(w, key, query)

	case r.Method == http.MethodPost && hasKey && query.Get("uploadId") != "":
		f.handleCompleteMultipart(w, bucket, key, query.Get("uploadId"))

	case r.Method == http.MethodDelete && hasKey && query.Get("uploadId") != "":
		delete(f.uploads, query.Get("uploadId"))
		w.WriteHeader(http.StatusNoContent)

	case r.Method == http.MethodGet && !hasKey:
		f.handleList(w, query)

	case r.Method == http.MethodPut && hasKey:
		body, err := io.ReadAll(r.Body)
		if err != nil {
			writeS3Error(w, http.StatusBadRequest, "InvalidRequest", err.Error())
			return
		}
		f.objects[key] = body
		f.modTime[key] = time.Now()
		w.WriteHeader(http.StatusOK)

	case r.Method == http.MethodGet && hasKey:
		body, ok := f.objects[key]
		if !ok {
			writeS3Error(w, http.StatusNotFound, "NoSuchKey", "The specified key does not exist.")
			return
		}
		f.serveObject(w, r, body)

	case r.Method == http.MethodHead && hasKey:
		body, ok := f.objects[key]
		if !ok {
			writeS3Error(w, http.StatusNotFound, "NotFound", "Not Found")
			return
		}
		w.Header().Set("Content-Length", strconv.Itoa(len(body)))
		w.Header().Set("ETag", `"`+etagFor(body)+`"`)
		w.WriteHeader(http.StatusOK)

	case r.Method == http.MethodDelete && hasKey:
		if _, ok := f.objects[key]; !ok {
			// S3 的 DeleteObject 对不存在的键也返回 204（幂等）。
			w.WriteHeader(http.StatusNoContent)
			return
		}
		delete(f.objects, key)
		delete(f.modTime, key)
		w.WriteHeader(http.StatusNoContent)

	default:
		writeS3Error(w, http.StatusMethodNotAllowed, "MethodNotAllowed", r.Method)
	}
}

// serveObject 处理 GET，支持 Range 请求。
func (f *fakeS3) serveObject(w http.ResponseWriter, r *http.Request, body []byte) {
	if rangeHeader := r.Header.Get("Range"); rangeHeader != "" {
		start, end, ok := parseRange(rangeHeader, int64(len(body)))
		if !ok {
			w.Header().Set("Content-Range", fmt.Sprintf("bytes */%d", len(body)))
			writeS3Error(w, http.StatusRequestedRangeNotSatisfiable, "InvalidRange", rangeHeader)
			return
		}
		slice := body[start : end+1]
		w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, len(body)))
		w.Header().Set("Content-Length", strconv.Itoa(len(slice)))
		w.WriteHeader(http.StatusPartialContent)
		_, _ = w.Write(slice)
		return
	}

	w.Header().Set("Content-Length", strconv.Itoa(len(body)))
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(body)
}

func (f *fakeS3) handleInitiateMultipart(w http.ResponseWriter, bucket, key string) {
	f.nextID++
	id := fmt.Sprintf("upload-%d", f.nextID)
	f.uploads[id] = &fakeUpload{key: key, parts: map[int][]byte{}}
	w.Header().Set("Content-Type", "application/xml")
	_ = xml.NewEncoder(w).Encode(struct {
		XMLName  xml.Name `xml:"InitiateMultipartUploadResult"`
		Xmlns    string   `xml:"xmlns,attr"`
		Bucket   string   `xml:"Bucket"`
		Key      string   `xml:"Key"`
		UploadId string   `xml:"UploadId"`
	}{
		Xmlns:    "http://s3.amazonaws.com/doc/2006-03-01/",
		Bucket:   bucket,
		Key:      key,
		UploadId: id,
	})
}

func (f *fakeS3) handleUploadPart(w http.ResponseWriter, r *http.Request, key string, query map[string][]string) {
	id := first(query["uploadId"])
	upload := f.uploads[id]
	if upload == nil || upload.key != key {
		writeS3Error(w, http.StatusNotFound, "NoSuchUpload", "upload not found")
		return
	}
	partNumber, err := strconv.Atoi(first(query["partNumber"]))
	if err != nil || partNumber <= 0 {
		writeS3Error(w, http.StatusBadRequest, "InvalidArgument", "partNumber")
		return
	}
	body, err := io.ReadAll(r.Body)
	if err != nil {
		writeS3Error(w, http.StatusBadRequest, "InvalidRequest", err.Error())
		return
	}
	upload.parts[partNumber] = body
	w.Header().Set("ETag", `"`+etagFor(body)+`"`)
	w.WriteHeader(http.StatusOK)
}

func (f *fakeS3) handleListParts(w http.ResponseWriter, key string, query map[string][]string) {
	id := first(query["uploadId"])
	upload := f.uploads[id]
	if upload == nil || upload.key != key {
		writeS3Error(w, http.StatusNotFound, "NoSuchUpload", "upload not found")
		return
	}
	marker, _ := strconv.Atoi(first(query["part-number-marker"]))
	numbers := make([]int, 0, len(upload.parts))
	for n := range upload.parts {
		if n > marker {
			numbers = append(numbers, n)
		}
	}
	sort.Ints(numbers)
	const page = 2
	truncated := false
	if len(numbers) > page {
		numbers = numbers[:page]
		truncated = true
	}
	type partXML struct {
		PartNumber int    `xml:"PartNumber"`
		ETag       string `xml:"ETag"`
		Size       int    `xml:"Size"`
	}
	parts := make([]partXML, len(numbers))
	for i, n := range numbers {
		body := upload.parts[n]
		parts[i] = partXML{PartNumber: n, ETag: `"` + etagFor(body) + `"`, Size: len(body)}
	}
	next := 0
	if truncated && len(numbers) > 0 {
		next = numbers[len(numbers)-1]
	}
	w.Header().Set("Content-Type", "application/xml")
	_ = xml.NewEncoder(w).Encode(struct {
		XMLName              xml.Name  `xml:"ListPartsResult"`
		Xmlns                string    `xml:"xmlns,attr"`
		Bucket               string    `xml:"Bucket"`
		Key                  string    `xml:"Key"`
		UploadId             string    `xml:"UploadId"`
		IsTruncated          bool      `xml:"IsTruncated"`
		NextPartNumberMarker int       `xml:"NextPartNumberMarker,omitempty"`
		Parts                []partXML `xml:"Part"`
	}{
		Xmlns:                "http://s3.amazonaws.com/doc/2006-03-01/",
		Bucket:               "test-bucket",
		Key:                  key,
		UploadId:             id,
		IsTruncated:          truncated,
		NextPartNumberMarker: next,
		Parts:                parts,
	})
}

func (f *fakeS3) handleCompleteMultipart(w http.ResponseWriter, bucket, key, id string) {
	upload := f.uploads[id]
	if upload == nil || upload.key != key {
		writeS3Error(w, http.StatusNotFound, "NoSuchUpload", "upload not found")
		return
	}
	numbers := make([]int, 0, len(upload.parts))
	for n := range upload.parts {
		numbers = append(numbers, n)
	}
	sort.Ints(numbers)
	var body []byte
	for _, n := range numbers {
		body = append(body, upload.parts[n]...)
	}
	f.objects[key] = body
	f.modTime[key] = time.Now()
	delete(f.uploads, id)
	w.Header().Set("Content-Type", "application/xml")
	_ = xml.NewEncoder(w).Encode(struct {
		XMLName xml.Name `xml:"CompleteMultipartUploadResult"`
		Xmlns   string   `xml:"xmlns,attr"`
		Bucket  string   `xml:"Bucket"`
		Key     string   `xml:"Key"`
		ETag    string   `xml:"ETag"`
	}{
		Xmlns:  "http://s3.amazonaws.com/doc/2006-03-01/",
		Bucket: bucket,
		Key:    key,
		ETag:   `"` + etagFor(body) + `"`,
	})
}

// handleList 实现 ListObjectsV2，并按 fakePageSize 强制分页。
func (f *fakeS3) handleList(w http.ResponseWriter, query map[string][]string) {
	prefix := first(query["prefix"])
	if prefix == "" {
		prefix = first(query["Prefix"])
	}
	delimiter := first(query["delimiter"])
	if delimiter == "" {
		delimiter = first(query["Delimiter"])
	}
	token := first(query["continuation-token"])
	if token == "" {
		token = first(query["ContinuationToken"])
	}

	keys := make([]string, 0, len(f.objects))
	for key := range f.objects {
		if strings.HasPrefix(key, prefix) {
			keys = append(keys, key)
		}
	}
	sort.Strings(keys)

	// delimiter 存在时，先折叠为「前缀之下的下一层目录」，
	// 这样分页/KeyCount/IsTruncated 都基于折叠后的集合，
	// 与真实 S3 的行为一致（否则会把深层对象也当成顶层返回）。
	commonPrefixes := []string{}
	if delimiter != "" {
		collapsed := make([]string, 0, len(keys))
		seen := map[string]bool{}
		for _, key := range keys {
			rest := strings.TrimPrefix(key, prefix)
			idx := strings.Index(rest, delimiter)
			if idx < 0 {
				collapsed = append(collapsed, key)
				continue
			}
			cp := prefix + rest[:idx+len(delimiter)]
			if !seen[cp] {
				seen[cp] = true
				commonPrefixes = append(commonPrefixes, cp)
			}
		}
		keys = collapsed
	}
	sort.Strings(commonPrefixes)

	offset := 0
	if token != "" {
		parsed, err := strconv.Atoi(token)
		if err != nil {
			writeS3Error(w, http.StatusBadRequest, "InvalidArgument", "bad token")
			return
		}
		offset = parsed
	}
	if offset > len(keys) {
		offset = len(keys)
	}

	end := offset + fakePageSize
	if end > len(keys) {
		end = len(keys)
	}
	page := keys[offset:end]
	f.pagesServed++

	type content struct {
		Key          string `xml:"Key"`
		Size         int64  `xml:"Size"`
		LastModified string `xml:"LastModified"`
		ETag         string `xml:"ETag"`
	}
	type commonPrefix struct {
		Prefix string `xml:"Prefix"`
	}
	type listResult struct {
		XMLName        xml.Name       `xml:"ListBucketResult"`
		Ns             string         `xml:"xmlns,attr"`
		Name           string         `xml:"Name"`
		Prefix         string         `xml:"Prefix"`
		Delimiter      string         `xml:"Delimiter,omitempty"`
		KeyCount       int            `xml:"KeyCount"`
		MaxKeys        int            `xml:"MaxKeys"`
		IsTruncated    bool           `xml:"IsTruncated"`
		NextToken      string         `xml:"NextContinuationToken,omitempty"`
		Contents       []content      `xml:"Contents"`
		CommonPrefixes []commonPrefix `xml:"CommonPrefixes"`
	}

	result := listResult{
		Ns:        "http://s3.amazonaws.com/doc/2006-03-01/",
		Name:      "bucket",
		Prefix:    prefix,
		Delimiter: delimiter,
		KeyCount:  len(page),
		MaxKeys:   fakePageSize,
	}
	for _, key := range page {
		result.Contents = append(result.Contents, content{
			Key:          key,
			Size:         int64(len(f.objects[key])),
			LastModified: f.modTime[key].UTC().Format(time.RFC3339),
			ETag:         `"` + etagFor(f.objects[key]) + `"`,
		})
	}
	if end < len(keys) {
		result.IsTruncated = true
		result.NextToken = strconv.Itoa(end)
	}

	// delimiter 存在时，把「前缀之下的下一层目录」作为 CommonPrefixes 返回。
	if delimiter != "" {
		for _, cp := range commonPrefixes {
			result.CommonPrefixes = append(result.CommonPrefixes, commonPrefix{Prefix: cp})
		}
	}

	writeXML(w, result)
}

// handleMultiDelete 实现 CreateMultiObjectDelete（POST /bucket?delete）。
func (f *fakeS3) handleMultiDelete(w http.ResponseWriter, r *http.Request) {
	var payload struct {
		Objects []struct {
			Key string `xml:"Key"`
		} `xml:"Object"`
	}
	if err := xml.NewDecoder(r.Body).Decode(&payload); err != nil {
		writeS3Error(w, http.StatusBadRequest, "MalformedXML", err.Error())
		return
	}

	type deleted struct {
		Key string `xml:"Key"`
	}
	type deleteResult struct {
		XMLName xml.Name  `xml:"DeleteResult"`
		Ns      string    `xml:"xmlns,attr"`
		Deleted []deleted `xml:"Deleted"`
	}

	result := deleteResult{Ns: "http://s3.amazonaws.com/doc/2006-03-01/"}
	for _, object := range payload.Objects {
		delete(f.objects, object.Key)
		delete(f.modTime, object.Key)
		result.Deleted = append(result.Deleted, deleted{Key: object.Key})
	}
	writeXML(w, result)
}

func parseRange(header string, size int64) (int64, int64, bool) {
	spec := strings.TrimPrefix(header, "bytes=")
	startText, endText, ok := strings.Cut(spec, "-")
	if !ok {
		return 0, 0, false
	}

	start, err := strconv.ParseInt(strings.TrimSpace(startText), 10, 64)
	if err != nil || start < 0 || start >= size {
		return 0, 0, false
	}

	if strings.TrimSpace(endText) == "" {
		return start, size - 1, true
	}

	end, err := strconv.ParseInt(strings.TrimSpace(endText), 10, 64)
	if err != nil || end < start {
		return 0, 0, false
	}
	if end >= size {
		end = size - 1
	}
	return start, end, true
}

func first(values []string) string {
	if len(values) == 0 {
		return ""
	}
	return values[0]
}

// etagFor 生成一个稳定的伪 ETag（仅用于测试断言，不追求 MD5 语义）。
func etagFor(body []byte) string {
	return strconv.Itoa(len(body)) + "-testetag"
}

func writeXML(w http.ResponseWriter, value any) {
	payload, err := xml.Marshal(value)
	if err != nil {
		w.WriteHeader(http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/xml")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte(xml.Header))
	_, _ = w.Write(payload)
}

func writeS3Error(w http.ResponseWriter, status int, code, message string) {
	type s3Error struct {
		XMLName xml.Name `xml:"Error"`
		Code    string   `xml:"Code"`
		Message string   `xml:"Message"`
	}
	payload, _ := xml.Marshal(s3Error{Code: code, Message: message})
	w.Header().Set("Content-Type", "application/xml")
	w.WriteHeader(status)
	_, _ = w.Write([]byte(xml.Header))
	_, _ = w.Write(payload)
}

// startFakeS3 启动假服务端并返回驱动实例。
func startFakeS3(t interface {
	Helper()
	Cleanup(func())
	Fatalf(string, ...any)
}) (*Driver, *fakeS3) {
	fake := newFakeS3()
	server := httptest.NewServer(fake)
	t.Cleanup(server.Close)

	driver, err := New("s3", newOptionsForFake(server.URL))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	return driver.(*Driver), fake
}

// startFakeS3WithPrefix 启动假服务端，并带 key 前缀。
func startFakeS3WithPrefix(t interface {
	Helper()
	Cleanup(func())
	Fatalf(string, ...any)
}, prefix string) (*Driver, *fakeS3) {
	fake := newFakeS3()
	server := httptest.NewServer(fake)
	t.Cleanup(server.Close)

	options := newOptionsForFake(server.URL)
	options.Root = prefix

	driver, err := New("s3", options)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	return driver.(*Driver), fake
}
