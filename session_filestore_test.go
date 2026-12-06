package scs_test

import (
	"bytes"
	"encoding/gob"
	"fmt"
	"io/ioutil"
	"net/http"
	"net/http/cookiejar"
	"net/http/httptest"
	"net/url"
	"path/filepath"
	"testing"
	"time"

	scs "github.com/alexedwards/scs/v2"
	"github.com/alexedwards/scs/v2/filestore"
)

type fileInstance struct {
	manager *scs.SessionManager
	store   *filestore.FileStore
	server  *httptest.Server
}

func newFileInstance(t *testing.T, directory string, client *http.Client) *fileInstance {
	t.Helper()

	store, err := filestore.NewWithCleanupInterval(directory, 0)
	if err != nil {
		t.Fatal(err)
	}

	manager := scs.New()
	manager.Lifetime = time.Hour
	manager.Store = store

	mux := http.NewServeMux()
	mux.HandleFunc("/login", func(w http.ResponseWriter, r *http.Request) {
		manager.Put(r.Context(), "user", "alice")
		manager.Put(r.Context(), "nickname", "alice")
		fmt.Fprint(w, "logged-in")
	})
	mux.HandleFunc("/rename", func(w http.ResponseWriter, r *http.Request) {
		manager.Put(r.Context(), "nickname", "bob")
		fmt.Fprint(w, "renamed")
	})
	mux.HandleFunc("/profile", func(w http.ResponseWriter, r *http.Request) {
		nickname := manager.GetString(r.Context(), "nickname")
		if nickname == "" {
			fmt.Fprint(w, "anonymous")
			return
		}
		fmt.Fprint(w, nickname)
	})
	mux.HandleFunc("/logout", func(w http.ResponseWriter, r *http.Request) {
		if err := manager.Destroy(r.Context()); err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		fmt.Fprint(w, "logged-out")
	})

	server := httptest.NewServer(manager.LoadAndSave(mux))
	t.Cleanup(store.StopCleanup)
	t.Cleanup(server.Close)

	return &fileInstance{manager: manager, store: store, server: server}
}

func newCookieClient(t *testing.T) *http.Client {
	t.Helper()
	jar, err := cookiejar.New(nil)
	if err != nil {
		t.Fatal(err)
	}
	return &http.Client{Jar: jar}
}

func getBody(t *testing.T, client *http.Client, url string) (int, http.Header, string) {
	t.Helper()
	resp, err := client.Get(url)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	body, err := ioutil.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	return resp.StatusCode, resp.Header, string(body)
}

func cookieValue(t *testing.T, client *http.Client, rawURL, name string) string {
	t.Helper()
	u := mustParseURL(t, rawURL)
	cookies := client.Jar.Cookies(u)
	for _, cookie := range cookies {
		if cookie.Name == name {
			return cookie.Value
		}
	}
	return ""
}

func TestFileStoreHTTPInstancesShareSessionsAndSurviveRestart(t *testing.T) {
	directory := t.TempDir()
	client := newCookieClient(t)

	first := newFileInstance(t, directory, client)
	second := newFileInstance(t, directory, client)

	status, _, body := getBody(t, client, first.server.URL+"/login")
	if status != http.StatusOK || body != "logged-in" {
		t.Fatalf("login failed: status=%d body=%q", status, body)
	}

	status, _, body = getBody(t, client, second.server.URL+"/profile")
	if status != http.StatusOK || body != "alice" {
		t.Fatalf("second instance did not see login: status=%d body=%q", status, body)
	}

	status, _, body = getBody(t, client, second.server.URL+"/rename")
	if status != http.StatusOK || body != "renamed" {
		t.Fatalf("rename failed: status=%d body=%q", status, body)
	}

	status, _, body = getBody(t, client, first.server.URL+"/profile")
	if status != http.StatusOK || body != "bob" {
		t.Fatalf("first instance returned stale session: status=%d body=%q", status, body)
	}

	restarted := newFileInstance(t, directory, client)
	status, _, body = getBody(t, client, restarted.server.URL+"/profile")
	if status != http.StatusOK || body != "bob" {
		t.Fatalf("session did not survive restart: status=%d body=%q", status, body)
	}

	status, _, body = getBody(t, client, first.server.URL+"/logout")
	if status != http.StatusOK || body != "logged-out" {
		t.Fatalf("logout failed: status=%d body=%q", status, body)
	}

	status, _, body = getBody(t, client, second.server.URL+"/profile")
	if status != http.StatusOK || body != "anonymous" {
		t.Fatalf("logout was not visible to the other instance: status=%d body=%q", status, body)
	}
}

func TestFileStoreCorruptPayloadDoesNotCauseHTTP500(t *testing.T) {
	directory := t.TempDir()
	client := newCookieClient(t)
	instance := newFileInstance(t, directory, client)

	status, _, body := getBody(t, client, instance.server.URL+"/login")
	if status != http.StatusOK || body != "logged-in" {
		t.Fatalf("login failed: status=%d body=%q", status, body)
	}

	oldToken := cookieValue(t, client, instance.server.URL, instance.manager.Cookie.Name)
	if oldToken == "" {
		t.Fatal("session cookie was not set")
	}

	// The store can read this record, but the session codec cannot decode the
	// payload. This is the case which previously bubbled up as a 500.
	if err := instance.store.Commit(oldToken, []byte("not a gob session"), time.Now().Add(time.Hour)); err != nil {
		t.Fatal(err)
	}

	status, header, body := getBody(t, client, instance.server.URL+"/profile")
	if status != http.StatusOK {
		t.Fatalf("corrupt ticket caused status %d: %q", status, body)
	}
	if body != "anonymous" {
		t.Fatalf("expected a fresh session, got %q", body)
	}

	newToken := cookieValue(t, client, instance.server.URL, instance.manager.Cookie.Name)
	if newToken == "" || newToken == oldToken {
		t.Fatalf("expected a fresh session cookie; old=%q new=%q", oldToken, newToken)
	}
	if header.Get("Set-Cookie") == "" {
		t.Fatal("expected a replacement Set-Cookie header")
	}

	entries, err := ioutil.ReadDir(filepath.Join(directory, "corrupt"))
	if err != nil {
		t.Fatalf("corrupt record was not retained: %v", err)
	}
	if len(entries) == 0 {
		t.Fatal("corrupt record was not quarantined")
	}
}

func TestFileStoreReadsLegacyTicketWithoutDeadline(t *testing.T) {
	directory := t.TempDir()
	client := newCookieClient(t)
	instance := newFileInstance(t, directory, client)
	token := "legacy-token"

	payload, err := scs.GobCodec{}.Encode(time.Time{}, map[string]interface{}{
		"user":     "legacy",
		"nickname": "legacy-user",
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := ioutil.WriteFile(instance.store.Path(token), payload, 0600); err != nil {
		t.Fatal(err)
	}

	setCookie(t, client, instance.server.URL, instance.manager.Cookie.Name, token)

	status, _, body := getBody(t, client, instance.server.URL+"/profile")
	if status != http.StatusOK || body != "legacy-user" {
		t.Fatalf("legacy ticket was not restored: status=%d body=%q", status, body)
	}

	status, _, body = getBody(t, client, instance.server.URL+"/rename")
	if status != http.StatusOK || body != "renamed" {
		t.Fatalf("legacy ticket could not be updated: status=%d body=%q", status, body)
	}

	// The update must be written in the current format and remain readable by
	// another instance.
	other := newFileInstance(t, directory, client)
	status, _, body = getBody(t, client, other.server.URL+"/profile")
	if status != http.StatusOK || body != "bob" {
		t.Fatalf("migrated legacy ticket was not readable by another instance: status=%d body=%q", status, body)
	}
}

func TestFileStoreReadsLegacyValuesOnlyPayload(t *testing.T) {
	directory := t.TempDir()
	client := newCookieClient(t)
	instance := newFileInstance(t, directory, client)
	token := "legacy-values-token"

	var encoded bytes.Buffer
	encoder := gob.NewEncoder(&encoded)
	if err := encoder.Encode(map[string]interface{}{"nickname": "values-only"}); err != nil {
		t.Fatal(err)
	}
	if err := ioutil.WriteFile(instance.store.Path(token), encoded.Bytes(), 0600); err != nil {
		t.Fatal(err)
	}

	setCookie(t, client, instance.server.URL, instance.manager.Cookie.Name, token)
	status, _, body := getBody(t, client, instance.server.URL+"/profile")
	if status != http.StatusOK || body != "values-only" {
		t.Fatalf("values-only legacy payload was not restored: status=%d body=%q", status, body)
	}
}

func setCookie(t *testing.T, client *http.Client, rawURL, name, value string) {
	t.Helper()
	u := mustParseURL(t, rawURL)
	client.Jar.SetCookies(u, []*http.Cookie{{
		Name:  name,
		Value: value,
		Path:  "/",
	}})
}

func mustParseURL(t *testing.T, rawURL string) *url.URL {
	t.Helper()
	parsed, err := url.Parse(rawURL)
	if err != nil {
		t.Fatal(err)
	}
	return parsed
}
