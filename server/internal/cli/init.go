package cli

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os/exec"
	"slices"
	"strings"
	"time"

	"github.com/prettysmartdev/botcore/server/internal/data/instkey"
)

// What "botcore init" calls the Secret and the key in it, unless the person says
// otherwise. The chart and the operator have the same defaults.
const (
	keySecretName = "botcore-installation-key"
	keySecretKey  = "key"
	keyFileName   = "botcore-installation-key"
)

// initialize runs "botcore init". It wrote the starter project once, so the flags of
// that name "botcore new".
func initialize(ctx context.Context, e Env, args []string) int {
	if slices.ContainsFunc(args, func(arg string) bool {
		name, _, _ := strings.Cut(arg, "=")
		return name == "--lang" || name == "--dir" || arg == "--force"
	}) {
		fmt.Fprintln(e.Stderr, `botcore init: the starter project is written by "botcore new" now, with the same flags; "botcore init" sets up an installation`)
		return 2
	}
	if len(args) > 0 {
		return misused(e, "init", fmt.Errorf("unexpected argument %q", args[0]))
	}
	return initInstallation(ctx, e)
}

// asker asks the person at the terminal.
type asker struct {
	in  *bufio.Reader
	out io.Writer
	// stop ends when the person wants no more questions, as with Ctrl-C.
	stop <-chan struct{}
}

var (
	// errNoAnswer is for an input that ended.
	errNoAnswer = errors.New("the input ended before an answer came")
	errStopped  = errors.New("it was stopped before an answer came")
)

// line asks a question and returns the answer, or the default for an empty one.
func (a *asker) line(question, byDefault string) (string, error) {
	if byDefault != "" {
		fmt.Fprintf(a.out, "%s [%s]: ", question, byDefault)
	} else {
		fmt.Fprintf(a.out, "%s: ", question)
	}
	var text string
	var err error
	read := make(chan struct{})
	go func() { // a read from a terminal goes on when the command is stopped
		defer close(read)
		text, err = a.in.ReadString('\n')
	}()
	select {
	case <-a.stop:
		fmt.Fprintln(a.out)
		return "", errStopped
	case <-read:
	}
	if err != nil && text == "" {
		fmt.Fprintln(a.out)
		return "", errNoAnswer
	}
	if text = strings.TrimSpace(text); text == "" {
		text = byDefault
	}
	return text, nil
}

// yes asks a question that only "y" or "yes" says yes to.
func (a *asker) yes(question string) (bool, error) {
	answer, err := a.line(question+" (y/n)", "")
	answer = strings.ToLower(answer)
	return answer == "y" || answer == "yes", err
}

// kubectl is the person's own kubectl. botcore has no Kubernetes library for this.
type kubectl struct {
	path string
	// context is the one that every call names, once it is known. The current one can
	// change in another terminal while the person reads the question.
	context string
}

// run calls kubectl. What it is given on its standard input is in no argument, so no
// other program of the machine sees it.
func (k kubectl) run(ctx context.Context, stdin []byte, args ...string) (stdout string, stderr string, err error) {
	ctx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	if k.context != "" {
		args = append(args, "--context", k.context)
	}
	cmd := exec.CommandContext(ctx, k.path, args...)
	var out, errs bytes.Buffer
	cmd.Stdin, cmd.Stdout, cmd.Stderr = bytes.NewReader(stdin), &out, &errs
	err = cmd.Run()
	return strings.TrimSpace(out.String()), strings.TrimSpace(errs.String()), err
}

// canCreateSecrets asks the cluster whether this person may create Secrets in a
// namespace.
func (k kubectl) canCreateSecrets(ctx context.Context, namespace string) bool {
	out, _, err := k.run(ctx, nil, "auth", "can-i", "create", "secrets", "--namespace", namespace)
	return err == nil && out == "yes"
}

// initInstallation sets up an installation: it makes the key, has the person save it,
// and helps to get it to where the instances read it. It needs no database.
func initInstallation(ctx context.Context, e Env) int {
	const name = "init"
	if !e.Terminal || !e.InputTerminal {
		fmt.Fprintln(e.Stderr, `botcore init: this asks questions, and there is no terminal to ask in; in a script, "botcore key create" makes the key, and "botcore key create --output FILE" writes it to a new file`)
		return 1
	}
	out := e.Stdout
	ask := &asker{in: bufio.NewReader(e.Stdin), out: out, stop: ctx.Done()}
	key := instkey.New()

	fmt.Fprintln(out, "This sets up a botcore installation. It makes the installation key, which every instance of the installation needs, and helps to store it.")
	fmt.Fprintln(out)
	fmt.Fprintln(out, "The installation key, shown this once:")
	fmt.Fprintln(out)
	fmt.Fprintln(out, "    "+key.Reveal())
	fmt.Fprintln(out)
	fmt.Fprintln(out, "Save it now in a password manager or an encrypted vault. This is strongly recommended: botcore stores the key nowhere, and nothing can show it again.")
	fmt.Fprintln(out, "If the key is lost, no thread, message or token is lost with it. But no new instance can start then, until \"botcore key replace\" stores a new key while all instances are stopped. After that, the identifiers of tenants and runtimes in metrics and traces are new, and page tokens of lists that are open stop working.")
	fmt.Fprintln(out)
	for {
		saved, err := ask.yes("Is the key saved?")
		if err != nil {
			return failed(e, name, fmt.Errorf("%w; nothing was stored, and this key is of no use: run \"botcore init\" again", err))
		}
		if saved {
			break
		}
		fmt.Fprintln(out, "Save it first. This goes on once you answer y.")
	}
	fmt.Fprintln(out)

	stored, err := initSecret(ctx, e, ask, key)
	if err != nil {
		return failed(e, name, err)
	}
	if stored == nil {
		if stored, err = initFile(ask, key); err != nil {
			return failed(e, name, err)
		}
	}
	fmt.Fprintln(out)
	stored.next(out)
	return 0
}

// keyPlace is where "botcore init" has put the key.
type keyPlace struct {
	namespace, secret string // of the Kubernetes Secret, or
	file              string // the key file, or neither
}

// next says which setting gives the key to the instances.
func (p *keyPlace) next(out io.Writer) {
	secret := cmpString(p.secret, keySecretName)
	switch {
	case p.secret != "":
		fmt.Fprintf(out, "The Secret %s in the namespace %s has the key. Install botcore there with one of these:\n", p.secret, p.namespace)
	case p.file != "":
		fmt.Fprintf(out, "The file %s has the key. For Kubernetes, make the Secret from it in the namespace of the installation, and then delete the file:\n\n", p.file)
		fmt.Fprintf(out, "    kubectl create secret generic %s --from-file=%s=%s\n\n", keySecretName, keySecretKey, p.file)
		fmt.Fprintln(out, "Then install botcore with one of these:")
	default:
		fmt.Fprintln(out, "The key is stored nowhere but where you saved it. Give it to the instances with one of these:")
	}
	fmt.Fprintf(out, "  - Helm chart: --set installationKey.existingSecret.name=%s\n", secret)
	fmt.Fprintf(out, "  - Operator: spec.installationKeySecret: {name: %s, key: %s} in the Botcore resource\n", secret, keySecretKey)
	file := cmpString(p.file, "FILE")
	fmt.Fprintf(out, "  - botcore serve: %s=%s, with a file that holds the key and that only botcore's user can read\n", instkey.EnvFile, file)
	fmt.Fprintln(out, "Every instance of the installation needs this same key. One with another key refuses to start.")
}

func cmpString(a, b string) string {
	if a != "" {
		return a
	}
	return b
}

// initSecret offers to make the Kubernetes Secret, if the person's kubectl can. It
// returns nil if there is none: without kubectl, without the right, or after a no.
func initSecret(ctx context.Context, e Env, ask *asker, key instkey.Key) (*keyPlace, error) {
	out := e.Stdout
	path := e.Kubectl
	if path == "" {
		var err error
		if path, err = exec.LookPath("kubectl"); err != nil {
			fmt.Fprintln(out, "There is no kubectl on this machine, so no Kubernetes Secret is made.")
			return nil, nil
		}
	}
	k := kubectl{path: path}
	kctx, _, err := k.run(ctx, nil, "config", "current-context")
	if err != nil || kctx == "" {
		fmt.Fprintln(out, "kubectl has no current context, so no Kubernetes Secret is made.")
		return nil, nil
	}
	k.context = kctx
	cluster, _, _ := k.run(ctx, nil, "config", "view", "--minify", "--output", "jsonpath={.clusters[0].name}")
	namespace, _, _ := k.run(ctx, nil, "config", "view", "--minify", "--output", "jsonpath={..namespace}")
	namespace = cmpString(namespace, "default")
	if !k.canCreateSecrets(ctx, namespace) {
		fmt.Fprintf(out, "kubectl may not create Secrets in the namespace %s of the context %s, or can't reach the cluster, so no Kubernetes Secret is made.\n", namespace, kctx)
		return nil, nil
	}
	secret := keySecretName
	for {
		fmt.Fprintln(out, "kubectl can store the key as a Kubernetes Secret, where the Helm chart and the operator read it:")
		fmt.Fprintf(out, "    context:   %s\n    cluster:   %s\n    namespace: %s\n    Secret:    %s, with the key under %q\n", kctx, cluster, namespace, secret, keySecretKey)
		answer, err := ask.line("Create this Secret? y to create it, n for none, c to change the namespace or the name", "")
		if err != nil {
			return nil, err
		}
		switch strings.ToLower(answer) {
		case "y", "yes":
		case "c", "change":
			to, err := ask.line("Namespace", namespace)
			if err != nil {
				return nil, err
			}
			named, err := ask.line("Name of the Secret", secret)
			if err != nil {
				return nil, err
			}
			if !k.canCreateSecrets(ctx, to) {
				fmt.Fprintf(out, "kubectl may not create Secrets in the namespace %s. Nothing was changed.\n", to)
				continue
			}
			namespace, secret = to, named
			continue
		default:
			fmt.Fprintln(out, "No Secret was made.")
			return nil, nil
		}
		// "create" never replaces a Secret that is there. The key is in what kubectl
		// reads from its input, and in no argument.
		manifest, err := json.Marshal(map[string]any{
			"apiVersion": "v1", "kind": "Secret", "type": "Opaque",
			"metadata":   map[string]any{"name": secret, "namespace": namespace},
			"stringData": map[string]string{keySecretKey: key.Reveal()},
		})
		if err != nil {
			return nil, err
		}
		_, said, err := k.run(ctx, manifest, "create", "--namespace", namespace, "--filename", "-")
		if err == nil {
			fmt.Fprintf(out, "Created the Secret %s in the namespace %s.\n", secret, namespace)
			return &keyPlace{namespace: namespace, secret: secret}, nil
		}
		said = strings.ReplaceAll(said, key.Reveal(), "[installation key]") // kubectl doesn't print it, but nothing here ever shall
		if strings.Contains(said, "AlreadyExists") || strings.Contains(said, "already exists") {
			fmt.Fprintf(out, "The namespace %s has a Secret %s already. It is never replaced: it may hold the key of an installation that runs. Choose another name or namespace, or none.\n", namespace, secret)
			continue
		}
		fmt.Fprintf(out, "kubectl could not create the Secret: %s\n", cmpString(said, err.Error()))
		return nil, nil
	}
}

// initFile offers to write the key to a new file.
func initFile(ask *asker, key instkey.Key) (*keyPlace, error) {
	for {
		write, err := ask.yes("Write the key to a new file that only you can read?")
		if err != nil {
			return nil, err
		}
		if !write {
			return &keyPlace{}, nil
		}
		path, err := ask.line("File", keyFileName)
		if err != nil {
			return nil, err
		}
		if err := writeKeyFile(path, key); err != nil {
			fmt.Fprintf(ask.out, "%v\n", err)
			continue
		}
		fmt.Fprintf(ask.out, "Wrote the key to %s.\n", path)
		return &keyPlace{file: path}, nil
	}
}
