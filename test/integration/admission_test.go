// SPDX-License-Identifier: Apache-2.0

package integration_test

import (
	"bytes"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"fmt"
	"net/http"
	"testing"
	"time"

	admission "k8s.io/api/admission/v1"
	registration "k8s.io/api/admissionregistration/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
)

func testAdmission(t *testing.T, port int, hook registration.MutatingWebhook) {
	t.Helper()
	ca := x509.NewCertPool()
	if !ca.AppendCertsFromPEM(hook.ClientConfig.CABundle) {
		t.Fatal("invalid CA")
	}
	svc := hook.ClientConfig.Service
	transport := &http.Transport{TLSClientConfig: &tls.Config{RootCAs: ca, ServerName: svc.Name + "." + svc.Namespace + ".svc", MinVersion: tls.VersionTLS12}}
	defer transport.CloseIdleConnections()
	c := &http.Client{Transport: transport, Timeout: 10 * time.Second}
	req := admission.AdmissionReview{TypeMeta: metav1.TypeMeta{APIVersion: "admission.k8s.io/v1", Kind: "AdmissionReview"}, Request: &admission.AdmissionRequest{
		UID: "test", Name: "machine-controller-manager", Namespace: shootNS, Operation: admission.Create,
		Kind:     metav1.GroupVersionKind{Group: "apps", Version: "v1", Kind: "Deployment"},
		Resource: metav1.GroupVersionResource{Group: "apps", Version: "v1", Resource: "deployments"},
		Object:   runtime.RawExtension{Raw: []byte(`{"apiVersion":"apps/v1","kind":"Deployment","metadata":{"name":"machine-controller-manager","namespace":"shoot--demo--test"},"spec":{"template":{"spec":{"containers":[{"name":"machine-controller-manager","image":"mcm"}]}}}}`)},
	}}
	data, err := json.Marshal(req)
	if err != nil {
		t.Fatal(err)
	}
	res, err := c.Post(fmt.Sprintf("https://127.0.0.1:%d%s", port, *svc.Path), "application/json", bytes.NewReader(data))
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	var reply admission.AdmissionReview
	if err := json.NewDecoder(res.Body).Decode(&reply); err != nil {
		t.Fatal(err)
	}
	if reply.Response == nil || !reply.Response.Allowed || reply.Response.UID != "test" || !bytes.Contains(reply.Response.Patch, []byte("registry.example.org/mcm:v1")) {
		t.Fatalf("expected MCM patch: %+v", reply.Response)
	}
}
