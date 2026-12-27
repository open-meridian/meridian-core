# Installing a deployment

Follow this from top to bottom. It ends with a running Open Meridian deployment
that your firm's people sign in to, and it assumes you have not installed one
before.

If you have to stop and ask somebody a question, that is a defect in this page
rather than in you. Say which step, and what you had to ask.

**You will move between two places.** The **platform** is the site at
<https://open-meridian.com>, where deployments are registered and codes are
issued. The **deployment** is what you install into your own cluster. They are
deliberately separate: the platform never holds your positions, and it never
holds a private key.

Budget half an hour.

## Before you start

- A Kubernetes cluster, version 1.33 or newer, and `kubectl` already pointing
  at it. A laptop cluster (k3s, Rancher Desktop, kind, Docker Desktop) is fine
  for trying this. The chart refuses an older cluster before it installs
  anything, and `meridian doctor` checks.
- `helm`, version 3.14 or newer; `meridian doctor` checks.
- The `meridian` CLI, on macOS or Linux:

  ```bash
  curl -fsSL https://raw.githubusercontent.com/open-meridian/meridian-cli/main/install.sh | sh
  ```

  It drives your own `helm` and `kubectl`, and prints each command it runs.
- An account on the platform, in a project, holding **owner** or **admin**.
  Signing up and creating a project is free and needs no company; in somebody
  else's project, whoever owns it can make you an admin. Nothing else on this
  page will work without it.

You do **not** need to prepare a key or create a Secret. The deployment makes
its own key, and the set-up wizard writes its own Secrets. If an older
instruction told you to generate a key, ignore it.

Check the cluster before anything else:

```bash
meridian doctor
```

It answers whether this machine and this cluster can run a deployment, and
names the fix for anything that would stop the install: the cluster and your
rights in it, Helm's version, a storage class, the image, the platform, and
this machine's clock.

**Without the CLI** everything here is still possible: the steps say what
each command does by hand. Nothing about a deployment depends on the CLI.

### Three decisions, made now

Each is easier to make before you install than after.

**Where the database lives.**

| | Use this when | What you are agreeing to |
|---|---|---|
| **One this deployment brings** | Trying the product, or developing against it | It is started in your cluster, and its roles and passwords are made for you. It survives Open Meridian being removed and installed again. It is lost with the cluster, and **nobody backs it up** |
| **One you already run** | Anything you depend on | Your own Postgres, one in Docker, or a managed one from your cloud. You create two roles first — see below — and both are tested before anything is written |

If you are pointing at a database you run, make it two roles before you go on.
The **migrating** role may create tables; the **serving** role must not. Two
roles rather than one because the deployment runs day to day as something that
could not alter its own schema if it were compromised:

```sql
CREATE DATABASE meridian;
CREATE ROLE meridian_migrate LOGIN PASSWORD 'a-password-you-choose';
CREATE ROLE meridian_app LOGIN PASSWORD 'another-password-you-choose';
GRANT ALL ON DATABASE meridian TO meridian_migrate;
```

The wizard tests both and names the statement that fixes what it finds, so you
do not have to get the grants exactly right here.

Each component then connects as a login of its own, so one component's query
past its 5 s statement timeout is cancelled and refused on its own, never
holding the database for the rest. Make them before you run the wizard, with
the serving role's password, each a member of the serving role:

```sql
CREATE ROLE meridian_lake LOGIN PASSWORD 'the-serving-password' IN ROLE meridian_app;
ALTER ROLE meridian_lake SET statement_timeout = '5s';
ALTER ROLE meridian_lake SET jit = off;
-- and the same for meridian_bor, meridian_instrument, meridian_street,
-- meridian_conductor and meridian_dashboard
```

Grant them nothing else: the install and each upgrade grant what they need.
The wizard and each upgrade's preflight try every login with the serving role's
password, check that it is a member of the serving role, and stop with the
statement that makes any that fails. The one
exception is `meridian_dashboard`: until it is made, the dashboard connects as
`meridian_app`, and the preflight warns. A database this deployment brings is
given them for you.

**How people reach it.** Through the chart's Ingress, by a name, or not from
outside the cluster at all until you arrange it.

| | Use this when | What you pass to `meridian up` |
|---|---|---|
| **The chart's Ingress, by your name** | Your firm's cluster, with an ingress controller, which almost every one has | `--host meridian.firm.example`, and a values file naming the Secrets that hold its certificates: one for the name, one for `*.plugins.<the name>` |
| **The chart's Ingress, on a laptop** | Trying it on Rancher Desktop, Docker Desktop or k3s | Nothing: it is `https://meridian.localhost`, with a certificate from your machine's own certificate authority, which `meridian up` makes |
| **A port-forward** | A cluster with no ingress controller | Nothing: `meridian up` forwards a port when it finds no controller, and holds it while you answer the wizard. `--no-ingress` asks for it anyway |

**It must be a name, not an address.** Each plugin's page is served on its own
name below the dashboard's, `<instance>.plugins.<host>`, so that one plugin's
page can never act as the person on the dashboard or on another plugin. An IP
address has no names below it, so the chart refuses one as the host. You need
DNS for the name and a wildcard below it, `*.plugins.<host>`, both pointing at
the ingress controller. On a laptop, any name ending `.localhost` needs
neither: every browser sends it to the machine it is on.

**How people sign in.** One of three, and unlike the database this one you
can leave until the wizard — nothing about it is passed at install.

| | |
|---|---|
| **Your OpenID Connect provider** | The deployment federates to it. Nothing of ours authenticates anybody. **It must return `auth_time`** — see step 7 |
| **Your LDAP** | The deployment binds to it directly: it forwards a password once, stores none, and reads each person's groups from your directory |
| **Neither** | The deployment holds the accounts itself, with hashed passwords and a lockout. For a firm with no directory of its own |

Nothing of Open Meridian's signs people in as a separate service, so there is no
identity server to size, version, back up or upgrade.

## 1. Register the deployment

On the platform: sign in, open your project, then **Deployments**, then
**Register deployment**. Give it a name you will recognise a year from now —
`production`, `uat` — and register it.

It now has an identifier, `DEP-` and some letters. **Copy it.** Every step
below wants it, and every assertion this deployment ever signs is about it.

## 2. Issue an enrolment code

On the deployment you just registered, open its menu and choose **Issue
enrolment code**.

The code is shown once, on that page, and lasts a day. Copy it now.

This is what the install carries instead of a key. The deployment generates its
own keypair inside your cluster, registers the public half using this code, and
the code is spent. Nobody handles a private key, and none passes through a
laptop, a shell history, or a backup on its way in.

Two things that will save you a confusing minute later: issuing a second code
expires the first, and a deployment that has already enrolled a key is refused
one altogether. A **retired** deployment is refused one too — return it to
service first.

## 3. Install the chart

Put the enrolment code in the environment rather than on the command line,
where your shell's history would keep it, and install with your identifier,
copied exactly as the platform shows it, `DEP-` included:

```bash
export MERIDIAN_ENROLMENT_CODE=ENR-XXXX-XXXX-XXXX
meridian up --id DEP-01M3GZ8K4Q7T2V9W6X5Y3R1N0P --host meridian.firm.example -f ingress.yaml
```

`ingress.yaml` names the Secrets holding the certificates. Leave
`pluginsSecretName` out when the first certificate covers both names:

```yaml
ingress:
  tls:
    secretName: meridian-tls
    pluginsSecretName: meridian-plugins-tls
```

On a laptop, `meridian up --id DEP-01M3GZ8K4Q7T2V9W6X5Y3R1N0P` is the whole command: it is
reached as `https://meridian.localhost`, which needs no DNS. The certificate is
your machine's own: the first time, `meridian up` makes a certificate
authority for Open Meridian and this machine, in its configuration directory,
able to sign names under `.localhost` and nothing else. It says what that is
for, then on macOS offers to add it to your login keychain (macOS asks for
your password itself); elsewhere it prints the command that trusts it. It
prints where the authority's certificate is, and the `NODE_EXTRA_CA_CERTS`
line a Node-based client such as Claude Code may need. An agent signs in to a
deployment's MCP over HTTPS alone, which is why a laptop's install is HTTPS
too. The chart serves plain HTTP only when `ingress.plainHttp` turns it on,
which is for the cluster tests and nothing else.
Where the cluster has no ingress controller, it forwards a local port
instead, and `--no-ingress` asks for that anyway.

That is all an install is given, on every branch. How people sign in is
answered in the wizard, not here. The namespace is `meridian` (`-n` for
another), and you do not tell it where the platform is.

**A sandbox for writing plugins** adds `--development`. It may then run plugin
code as it is being written, which nobody has reviewed, and every page says
so. Never on a deployment your firm depends on: it is set at install and
nowhere else, and turning it off stops every plugin running that way.

`meridian up` runs `meridian doctor` first, then installs, waits for the
dashboard, and prints the wizard's address. It prints the Helm command it ran,
so you can see exactly what it did.

If you watch the pods while it comes up (`kubectl --namespace meridian get
pods`), **some of them will sit in an error, and that is what a correct install
looks like at this point.** Expect this:

| | |
|---|---|
| `broker`, `conductor`, `dashboard`, `first-run` | reach **1/1**. These are what serve you the wizard |
| `key` | **Completed** — the deployment has made its own keypair |
| `street`, `instrument`, `migrate` | **`CreateContainerConfigError`**, and they stay there |

That last row is not a failure. The chart creates the database Secret empty,
for the wizard to fill, so those three report `couldn't find key url in Secret
…-database`. They cannot start without a database and there is not one yet.
They retry by themselves and come up a minute or two after you apply the
wizard; nothing needs restarting and nothing needs deleting.

The conductor and the dashboard treat that same key as optional, which is
exactly what lets a fresh install serve a wizard at all.

If you are watching this in a graphical cluster tool, it will report an error
count for those three. Ignore it until after step 7.


## 4. Check the deployment enrolled, and that the key is yours

The conductor enrols by itself while the pods come up. Confirm it on the
platform: the deployment now shows **Connected**, and lists a key with a
**fingerprint**.
You will compare it against the deployment's own in the next step. Do not skip
that comparison: it is the one check that tells you the key registered against
your deployment is the one your cluster made, rather than one somebody else
enrolled with a code that reached them.

## 5. Issue a first-run code

On the platform, on the same deployment: **Issue first-run code**. It is
offered once the deployment shows **Connected**, which the enrolment in step 4
brings about.

Single use, one day. It is what opens the wizard. It is separate from the
enrolment code because enrolling is a machine proving what it is, and this is a
person proving they are allowed to set it up.

## 6. Open the wizard

Open the address `meridian up` printed: `https://<your name>/first-run`, or
`https://meridian.localhost/first-run` on a laptop. Nothing about the wizard is
open to whoever finds it: it asks for the first-run code before anything else,
and it is gone once applied.

With `--no-ingress`, it printed `http://127.0.0.1:8443/first-run` and holds a
port-forward open there until you press Ctrl-C, which you do once the wizard
says it is done.

**Compare the fingerprints now.** The page shows this deployment's identifier
and its key's fingerprint before it asks for anything. It must match what the
platform showed in step 4. If it does not, somebody else spent your enrolment
code: revoke that key on the platform, issue a fresh code, and start again at
step 2.

Then enter the first-run code and continue.

## 7. Answer the wizard

Five steps, one at a time: **Database**, **Signing in**, **Administrators**,
**Address**, and **Review and apply**. Nothing is written until you press
**Apply**, and **Test** may be pressed as often as you like; what it finds is
shown at the step it is about.

**Database.** Choose the route you decided on. *Start one inside this cluster*
asks you for nothing further. *Use a Postgres you already run* wants the host,
port, database name, TLS mode, and the two roles with their passwords.

**Signing in.** Choose one of the three, and answer only that part.

- *Our own OpenID Connect provider* asks for the issuer, the client id, the
  client secret (none for a public client) and the claim carrying groups. The
  issuer must be **exactly** what your provider calls itself, trailing slash
  and all: Test reads your provider's discovery document and says so if one
  character is off. Leave *other audiences* empty unless your provider puts
  something besides the client id in a token's audience — some add the
  project the client belongs to, and then every sign-in is refused until
  that is listed here.
- *Our LDAP or Active Directory* asks for the servers, where people are, the
  account this deployment searches as, and how a person is found (`{}` is the
  name they type; empty is `(uid={})`, and Active Directory usually wants
  `(sAMAccountName={})`). Tick **StartTLS** for an `ldap://` address, or every
  password crosses your network as it was typed; an `ldaps://` address is
  already encrypted. Test binds with that account and reads where people are.
- *We have no directory: make me an account* asks for the login, email, name
  and password of the one account this deployment then holds.

**If you are using your own provider, it must return `auth_time`.** This is
the one thing about your provider that Open Meridian requires and that not every
provider does by default. It is what makes withdrawn access actually go away:
a provider with its own session can hand out a token without asking the person
anything, carrying groups your directory has since removed, and `auth_time` is
the only thing that says when they really authenticated. Open Meridian asks for it
correctly, with `max_age=0` and `prompt=login`, which obliges a provider to
answer under the OpenID Connect specification.

Check yours before you go on, because the failure comes at the very end and
reads like a problem with your directory:

| Provider | What you need to do |
|---|---|
| **Microsoft Entra ID** | **Add `auth_time` as an optional claim** on the app registration — Token configuration, add optional claim, ID token, `auth_time`. Entra does not send it otherwise |
| **Okta** | Nothing. It is sent automatically when `prompt=login` or `max_age=0` is asked for, which Open Meridian does |
| **Ping** | Check. Their documentation does not say either way; sign in once and look at the token |
| **dex** | Not usable. It does not implement `auth_time`, and the request to add it has been open since 2017 |

If your provider cannot return it, stop here and talk to us rather than
working around it: the alternative is a deployment where somebody removed from
a group keeps their access until their session happens to end.

**Administrators.** Who runs this deployment once it is set up. With a
directory, name a group — its members hold deployment admin, and adding
somebody later is a change in your directory rather than here. With no
directory, the account you just described is the administrator and this is left
empty.

**Spell the group exactly.** It is not checked and cannot be: a directory
states a person's groups when they sign in, and it is not asked to list them.
A group that does not exist is a deployment nobody can administer, until
a first-admin code is redeemed: `/claim` takes one while no person has signed
in as a member of the administrators' group (and the group names no login).
Ask for a first-admin code on open-meridian.com, sign in, redeem it at
`/claim`, and correct the group in Settings. Once somebody has signed in as a
member, the group holds and `/claim` answers **Already claimed**.

**Address.** Where a browser reaches this deployment: the Ingress's name,
which the wizard offers when there is one. This is the address your staff will
use, not a `127.0.0.1` forward you may be reading this through, and it must be
a name for plugins' pages to have names below it.

Press **Test**. It checks every answer the way Apply will: the database roles,
your provider or directory (by connecting to it, from inside the cluster), the
addresses and the administrators. It names what it finds. Fix what it names, test again, and when it is clean
press **Apply**.

Applying writes it all at once and restarts what changed. It takes a couple of
minutes. The Job that writes gives its rights up when it finishes; a later
rollback, or an upgrade that fails part-way, can leave them bound until the
next upgrade or rollback.

While rolled back across this release, the configuration store's older copy
restarts naming the schema, its newer copies stay and are not ready, and nobody
holds its Lease. The dashboard can't be used, though its pod may show as ready
for a time. This is expected. Apply this release again; it returns in about a
minute.

## 8. Sign in

Stop the port-forward if you used one. Open the dashboard at the address you
gave it, and sign in through the directory you configured. The administrators you named hold
deployment admin from their first sign-in; nothing else needs redeeming, and
there is no code to type.

That is the install finished. To work with it from a terminal, bringing
plugins in and developing them, sign the CLI in as yourself:

```bash
meridian connect https://meridian.firm.example
```

It opens the deployment's own sign-in in your browser and never takes a
password; the `meridian` CLI's README goes on from there.

## When something is not right

| What you see | What it means | What to do |
|---|---|---|
| `meridian doctor` or `meridian up` stops before installing | Something it checked would stop the install | Do what it names, and run it again. Nothing was installed |
| The wizard asks for an enrolment code, not a first-run code | The conductor could not enrol — usually a code already spent or expired | Issue a fresh enrolment code and enter it on that page. Nothing needs reinstalling |
| The fingerprints differ | Somebody else spent your enrolment code | Revoke that key on the platform, issue a new code, re-enrol. Do not continue |
| "this deployment is retired" | It was taken out of service on the platform | Return it to service there. Codes are refused while it is retired |
| "already enrolled" when issuing an enrolment code | It holds a key already | If the cluster still has it, it is enrolled and needs no code; to give it another key, use **Add a key** on the deployment, signed in. If you deleted the namespace, see **Starting over** below |
| The only administrator of an account-holding deployment lost their password | Nobody else can sign in to reset it | On the platform, an owner or admin of the project uses **Issue password-reset code**. At the deployment's sign-in page, **Lost your password?** takes the code, the login and a new password |
| The wizard's database test names a missing grant | Your roles need it | Run the statement it names, then test again |
| "the directory did not say when this person authenticated" | Your provider returned no `auth_time` | See the table in step 7. On Entra, add it as an optional claim on the app registration; nothing in the deployment needs changing |
| An upgrade stops at its preflight, naming `broker_logins` | In your own broker's Secret (`broker.existingSecret`), a key that `broker.borKey`, `broker.conductorKey`, `broker.lakeKey` or `broker.streetKey` names is missing, or holds another login. A URL with no user isn't checked | Nothing was changed. Follow the comment above `broker.conductorKey` in the chart's values.yaml, then upgrade again |
| `street`, `instrument` or `migrate` still in error **after** applying | They may not have retried yet | Give them two minutes. If they persist, read the message: a key named there that is still missing means the apply did not write the database Secret |

## Starting over

If you delete the namespace to begin again (`meridian down --delete-namespace`) — reasonable while you are learning
the shape of this — **the deployment's private key goes with it.** It lived
only in that cluster, which is the point of it: nobody ever handled it, and
there is no copy anywhere to restore.

The platform still holds the public half, so that deployment now refuses a new
enrolment code. That refusal is deliberate rather than an oversight: a code
that still worked after a deployment had enrolled would be a second way to
register a key for a live deployment, which is the thing worth stealing.

Two ways on, and the first is usually what you want:

1. **Revoke the key, then issue a fresh enrolment code.** On the deployment's
   page the key is listed with its fingerprint and a Revoke button. Once it
   holds no key, `Issue enrolment code` works again and you start from step 2
   with the same identifier. Keeping the identifier matters: it is the subject
   of every assertion that deployment ever signed.
2. **Register a new deployment**, and start from step 1. Simplest if you are
   only experimenting and do not care about the old identifier. Retire the old
   one so it stops appearing in the list.

Deleting the namespace also removes the database if this deployment brought
one, along with everything in it. Nothing warns you and nothing backs it up.

## Capacity

What one deployment holds before something becomes the bottleneck, measured
by `make bench` on the development machine: an Apple M3 Pro (12 cores), the
stores in the gate's Linux containers under Rancher Desktop, Postgres 16, the
store tests' own build, 2026-10-26; the lake's three rows again on
2026-11-10, after its record path was batched, two runs on the bench's own
Postgres beside a running development deployment. These are measurements on
one machine, not promises; run `make bench` on yours. The gate runs a guard on each at a
size it can afford, and fails where one falls to a quarter of what is stated
here.

| What | Measured |
|---|---|
| The lake recording a 200-series chain, a quote round at a time | 12,000 to 15,500 rows a second, flat from 20,000 to 400,000 rows (1,500 to 1,800 on the same runs before the record path was batched) |
| The lake reading every row of it | 82,000 to 92,000 rows a second at 20,000 rows; 63,000 to 73,000 at 100,000; 62,000 to 72,000 at 400,000 |
| The lake's latest read of it (one row per series) | 14 ms at 20,000 rows; 19 to 20 ms at 100,000; 35 to 66 ms at 400,000 |
| The plugin catalogue at 2,000 versions and 2,000 launches | 6 pages, the largest 508 KiB of the 512 KiB budget; all six in 167 ms |
| The configuration store at the same | 623 versions and 1,650 launches recorded a second; a snapshot in 61 ms |
| The dashboard's access records, against the broker's 1 MiB | 361 bytes a person; about 2,180 people before the upgrade preflight warns at three quarters |
| The analytics engine on the tree (`crates/analytics-engine/BENCHMARK.md`) | a 1,920-option chain inverted at bid, mid and ask with greeks in 1.8 s on one worker: about 1,060 options a second |

The latest read is answered by an index, one probe a series, so it stays
within tens of milliseconds as a subject's chain grows to 400,000 rows. A
lake records a batch in one statement read and one COPY, so its record rate
no longer falls with the round trips a row once made. The access records are
the first bottleneck: one answer of every person, group and permission, so a
deployment past about 2,000 people is warned at its next upgrade.

The lake's memory follows how many readers load a chain at once, not how much
it keeps: each read's whole answer is built once, and a chain's statistics
peak near 80 MiB while one is built. The lake builds two at once
(`lake.maxConcurrentAnswers`, 1 to 8) and the rest wait their turn; each
built answer is held for its next pages within 64 MiB in all, counted at what
it really holds in memory. Its allocator maps every allocation of 128 KiB or
more on its own and hands it back when it is freed (`lake.mallocMmapThreshold`,
131072 bytes), so a burst of readers does not leave the lake resident at its
peak: left to glibc, dev's lake reached its 1 GiB limit at startup while
holding about 250 MiB live. Set it to
1 where the lake's memory limit is under 512 MiB, or where it has restarted
for its memory while many readers loaded chains; a burst of readers then
waits longer. Raise it only with the lake's limit raised to match, about
80 MiB for each more ([deploy/chart/README.md](deploy/chart/README.md), "The
lake's memory").

## What to back up

If you pointed at a database you run, back it up as you back up any other.

If the deployment brought its own database, there is nothing to back up and
nothing backing it up. That is the trade you accepted before you started; it is a fine
trade for a trial and the wrong one for anything you depend on.

## Removing it

```bash
meridian down
```

This uninstalls the deployment. It keeps the namespace, and with it the disk of a
database the deployment brought, because Helm never created that claim —
Kubernetes did, and Kubernetes keeps it — and the deployment's key. Installing
again picks both back up, with the data. To be rid of them,
`meridian down --delete-namespace`. Neither asks: saying it is the decision.

Retiring the deployment on the platform is a separate act, and the one that
revokes its keys and stops its codes working. Uninstalling the chart leaves the
platform still believing the deployment exists.

---

For what each chart value does, see [deploy/chart/README.md](deploy/chart/README.md).
The CLI is [meridian-cli](https://github.com/open-meridian/meridian-cli); its
README covers answering the wizard from a file, and bringing plugins in. No
install depends on it.
