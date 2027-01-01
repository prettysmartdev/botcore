package controller

import (
	"cmp"
	"context"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"strings"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	"github.com/prettysmartdev/botcore/operator/api/v1alpha1"
	"github.com/prettysmartdev/botcore/operator/internal/render"
	"github.com/prettysmartdev/botcore/server/installation"
)

// fingerprintKey is the key of the Secret that render.Fingerprint makes.
const fingerprintKey = "key"

// identity is which database an installation is told to use, by the content of its
// Secrets. What else changes in a Secret, such as its annotations, doesn't matter.
type identity struct {
	// database has a checksum of the URL and where it is read from, one of the direct URL,
	// and one of the schema. If one of them differs, it may be another database, so
	// instances of both never run at once. One that can't be read is empty.
	database [3]string
	// ca changes with the certificate that the database is known by.
	ca string
	// key changes with the installation key. Only the reconciler of a Botcore sets it,
	// because the Jobs for tokens work without that key.
	key string
	// sum makes a checksum with the key of the Secret that render.Fingerprint makes. It is
	// nil if there is none yet.
	sum func(parts ...string) string
	// missing says what isn't there. Then the rest is only good for differs.
	missing string
}

// annotation is what render.DatabaseAnnotation gets. It changes with everything that a
// pod reads only at its start.
func (i identity) annotation() string {
	database := strings.Join(i.database[:], "-")
	return database + "." + i.ca + "." + i.key
}

// differs reports whether the pods of a Deployment were made for another database, as far
// as that can be told from what is there.
func (i identity) differs(d *appsv1.Deployment) bool {
	database, _, _ := strings.Cut(d.Spec.Template.Annotations[render.DatabaseAnnotation], ".")
	made := strings.Split(database, "-")
	for n, now := range i.database {
		if now != "" && (len(made) != len(i.database) || made[n] != now) {
			return true
		}
	}
	return false
}

// identify reads the Secrets of a database. A URL has a password, and everybody who may
// see a pod sees its annotations. So they get a keyed checksum, and the key is in a
// Secret of the installation. If that one is lost, there is another key, and the database
// counts as another one: that costs a restart and never mixes two. Only the reconciler of
// a Botcore makes the key. For the others the identity is missing until then.
func (r *Base) identify(ctx context.Context, b *v1alpha1.Botcore, makeKey bool) (identity, error) {
	d := b.Spec.Database
	var read [3][]string // the parts of each checksum, or nil if it can't be read
	var missing string
	for i, s := range []struct {
		ref *v1alpha1.KeyRef
		key string
	}{{&d.URLSecret, "url"}, {d.DirectURLSecret, "url"}, {d.CASecret, "ca.crt"}} {
		if s.ref == nil {
			continue
		}
		key := s.key
		if s.ref.Key != "" {
			key = s.ref.Key
		}
		secret := &corev1.Secret{}
		if err := r.Live.Get(ctx, client.ObjectKey{Namespace: b.Namespace, Name: s.ref.Name}, secret); apierrors.IsNotFound(err) {
			missing = cmp.Or(missing, "there is no Secret "+s.ref.Name)
			continue
		} else if err != nil {
			return identity{}, err
		}
		v, ok := secret.Data[key]
		if !ok || len(v) == 0 {
			missing = cmp.Or(missing, fmt.Sprintf("the Secret %s has nothing under the key %s", s.ref.Name, key))
			continue
		}
		read[i] = []string{s.ref.Name, key, string(v)}
	}
	// With a new key everything would seem to differ, and that has to wait until all is there.
	key, err := r.fingerprint(ctx, b, makeKey && missing == "")
	if err != nil {
		return identity{}, err
	}
	if key == nil {
		return identity{missing: cmp.Or(missing, "the operator hasn't looked at the database yet")}, nil
	}
	sum := func(parts ...string) string {
		h := hmac.New(sha256.New, key)
		for _, p := range parts {
			fmt.Fprintf(h, "%d:%s", len(p), p)
		}
		return hex.EncodeToString(h.Sum(nil)[:16])
	}
	out := identity{missing: missing, sum: sum}
	if read[0] != nil {
		out.database[0] = sum(read[0]...)
	}
	if read[1] != nil || d.DirectURLSecret == nil {
		out.database[1] = sum(read[1]...)
	}
	out.database[2] = sum(d.Schema)
	if read[2] != nil {
		out.ca = sum(read[2]...)
	}
	return out, nil
}

// keyTrouble says why the installation key can't be used, without any part of what is in
// the Secret.
type keyTrouble struct{ reason, message string }

// installationKey reads the installation key of b. If it can't be used, there is a
// keyTrouble. The key is for the moment only: nobody keeps it, and it goes into no status,
// no Event, no annotation and no log.
func (r *Base) installationKey(ctx context.Context, b *v1alpha1.Botcore) (installation.Key, *keyTrouble, error) {
	ref := b.Spec.InstallationKeySecret
	name := cmp.Or(ref.Key, "key")
	secret := &corev1.Secret{}
	if err := r.Live.Get(ctx, client.ObjectKey{Namespace: b.Namespace, Name: ref.Name}, secret); apierrors.IsNotFound(err) {
		return installation.Key{}, &keyTrouble{"SecretMissing", fmt.Sprintf(
			"there is no Secret %s, which has the installation key. \"botcore init\" makes one, and the operator never does", ref.Name)}, nil
	} else if err != nil {
		return installation.Key{}, nil, err
	}
	text := secret.Data[name]
	if len(text) == 0 {
		return installation.Key{}, &keyTrouble{"SecretMissing", fmt.Sprintf(
			"the Secret %s has nothing under the key %s, where the installation key should be", ref.Name, name)}, nil
	}
	key, err := installation.ParseKey(string(text))
	if err != nil { // it has no part of the text
		return installation.Key{}, &keyTrouble{"InstallationKeyInvalid", fmt.Sprintf(
			"what the Secret %s has under the key %s can't be used: %v", ref.Name, name, err)}, nil
	}
	return key, nil, nil
}

// fingerprint returns the key of the checksums, or nil if there is none and it isn't to
// be made.
func (r *Base) fingerprint(ctx context.Context, b *v1alpha1.Botcore, makeKey bool) ([]byte, error) {
	s := &corev1.Secret{}
	err := r.Live.Get(ctx, client.ObjectKey{Namespace: b.Namespace, Name: render.FingerprintSecret(b.Name)}, s)
	switch {
	case err == nil && !metav1.IsControlledBy(s, b):
		return nil, &takenError{"Secret", s.Name}
	case err == nil && len(s.Data[fingerprintKey]) >= 16:
		return s.Data[fingerprintKey], nil
	case client.IgnoreNotFound(err) != nil:
		return nil, err
	case !makeKey:
		return nil, nil
	}
	key := make([]byte, 32)
	rand.Read(key)  // it never fails
	if err == nil { // somebody has emptied it
		s.Data = map[string][]byte{fingerprintKey: key}
		return key, r.Client.Update(ctx, s, fieldOwner)
	}
	s = render.Fingerprint(b)
	s.Data = map[string][]byte{fingerprintKey: key}
	if err := controllerutil.SetControllerReference(b, s, r.Scheme); err != nil {
		return nil, err
	}
	if err := r.Client.Create(ctx, s, fieldOwner); apierrors.IsAlreadyExists(err) {
		// The next look reads the one that is there.
		return nil, apierrors.NewConflict(corev1.Resource("secrets"), s.Name, err)
	} else if err != nil {
		return nil, err
	}
	return key, nil
}
