# Conduktor Self-service quick start

A worked example of Conduktor Self-service you can run on a laptop. The full tutorial is
below; a narrated version lives at
[docs.conduktor.io](https://docs.conduktor.io/guide/tutorials/get-started-with-self-service).

## Why Self-service

As Kafka adoption grows, central teams hit a tradeoff: they review every resource request properly and become the bottleneck, or they skim and let misconfigurations reach production.

Access requests are even harder because the central team has to approve them without knowing whether the data is sensitive or who should see it. Approvals go through anyway, periodic reviews slip, and "who can read this topic?" turns into a multi-day search through ACLs, tickets and spreadsheets when an auditor or an incident asks. Teams that want isolation ask for their own cluster, so cluster count grows faster than the workload does.

With Conduktor Self-service, responsibility is federated. The platform team declares **each application's owner**, **what resources it owns**, and **what rules its resources have to follow**. Application teams **create, change, share, or delete their own resources** inside those boundaries. Conduktor Self-service validates every change at apply time against the rules, with custom error messages to tell them what to fix. Ops protects the infrastructure while the developers with business context make decisions about their data.

Moreover, having a proper ownership database turns out to be handy elsewhere in Console:

- [Stream lineage](https://docs.conduktor.io/guide/conduktor-concepts/stream-lineage) resolves raw service account principals into named applications, so a graph of `sa-7f3a` and `svc-prod-2` becomes a graph of teams, with a view that hides everything Self-service doesn't manage.
- [Chargeback](https://docs.conduktor.io/guide/conduktor-concepts/chargeback) rolls infrastructure cost up by application and by application instance, because it can trace usage back through the service account to the application that produced it.
- [Alerts](https://docs.conduktor.io/guide/monitor-brokers-apps/alerts) belong to an application instance, so the team that owns a topic sees and manages the alerts on it.
- The Topic Catalog shows each topic's owner, schema, and documentation, allowing teams to maintain proper data products other teams can discover and use.

## Repository structure

```
platform/                    # Platform team resources
  clusters/                  #   KafkaCluster definitions
  groups/                    #   Console Groups, mapped from your IdP
  policies/                  #   ResourcePolicy guardrails
  applications/              #   Applications and ApplicationInstances
    website-analytics/
    heatmap/
  exceptions/                #   Agreed policy exceptions, applied with an AdminToken
    website-analytics/<instance>/
applications/                # Application team resources
  website-analytics/
    application-groups.yml   #   Console UI access, applied with an application API key
    dev/                     #   topics, subjects, connectors, permissions
    prod/
  heatmap/                   #   a second team, which reads website-analytics' data
    application-groups.yml
    dev/
```

`platform/` is managed exclusively by the platform team. `applications/<app>/`
belongs to the application team — in a real repo, enforced with CODEOWNERS.

## What's in here

| Resource | Where | What it does |
|---|---|---|
| `KafkaCluster` | `platform/clusters/` | The Kafka endpoint applications bind to |
| `Group` | `platform/groups/` | Console Groups that own applications |
| `Application` | `platform/applications/<app>/application.yml` | The unit of ownership: `website-analytics` and `heatmap` |
| `ApplicationInstance` | `platform/applications/<app>/<instance>.yml` | Binds the application to a specific environment: its cluster, service account, policies and resource boundary |
| `ResourcePolicy` | `platform/policies/` | Seven CEL guardrails on topics, subjects, connectors and application groups |
| `Topic`, `Subject` | `applications/<app>/<instance>/` | The resources the team manages day to day |
| `ApplicationGroup` | `applications/<app>/application-groups.yml` | Console UI access for the application's owners and team members |
| `ApplicationInstancePermission` | `applications/website-analytics/<instance>/` | Cross-team access grants |

### The two teams

| Application | Owner group | Owner | Service account (dev) |
|---|---|---|---|
| `website-analytics` | `website-analytics-owners` | `alice@conduktor.io` / `aliceP4ss!` | `sa-website-analytics-dev` |
| `heatmap` | `heatmap-owners` | `bob@conduktor.io` / `bobP4ss!` | `sa-heatmap-dev` |

website-analytics produces clickstream events. heatmap builds click heatmaps from them,
so it needs to read a topic it doesn't own — that's step 7.

### The policies

| Policy | Target | Description |
|---|---|---|
| `topic-naming` | Topic | Enforces `<app>.<descriptive-name>` naming |
| `topic-labels` | Topic | Requires `instance`, `business-unit`, `confidentiality`, `team` labels |
| `topic-rules-dev` | Topic | Dev rules (RF = 3, partitions 1-3) |
| `topic-rules-prod` | Topic | Strict prod rules (RF = 3, partitions 1-12, retention >= 1h, ISR >= 2) |
| `subject-rules` | Subject | Requires `-key` or `-value` suffix, explicit compatibility |
| `connector-rules` | Connector | Restricts plugin classes, `tasks.max` up to 8 |
| `appgroup-restrictions` | ApplicationGroup | On prod instances, only consume, view config and manage data quality |

Policies do nothing on their own. They apply because something references them. The first
six are named by `spec.policyRef` on each ApplicationInstance. The dev and prod instances
have the same shape, each with its own name, service account and resource prefixes, and they
differ by which topic policy they reference — that one line is the whole dev-versus-prod
story.

`appgroup-restrictions` is referenced from `application.yml` instead. An ApplicationInstance's
`spec.policyRef` accepts only `Topic`, `Connector` and `Subject` policies — an
`ApplicationGroup` policy has to attach at the Application level, where it covers every
instance.

---

# Tutorial

## Prerequisites

Docker, and a Conduktor license. Self-service is a licensed feature: without a license
Console runs on the Free plan and rejects every Self-service API call with a 403.
[Get a license](https://www.conduktor.io/contact/demo/) if you don't have one.

## 1. Start the stack

```bash
export CDK_LICENSE=<your-license-key>
./start.sh
```

This brings up Console with its Postgres and monitoring containers, a three-broker Kafka
cluster, Schema Registry, Conduktor Gateway and the Conduktor CLI. It returns once every
container is healthy. Log in at [http://localhost:8080](http://localhost:8080) as
`admin@conduktor.io` / `adminP4ss!` to watch resources appear as you create them. Two more
local users stand in for the application teams: `alice@conduktor.io` / `aliceP4ss!`
and `bob@conduktor.io` / `bobP4ss!`.

## 2. Mint an admin token

`conduktor token create admin` logs in with `CDK_USER`/`CDK_PASSWORD` to create your first
token, so there's no key to copy out of the UI. Pass the credentials to this one command
rather than storing them anywhere:

```bash
ADMIN_TOKEN=$(docker compose exec -T \
  -e CDK_USER=admin@conduktor.io \
  -e CDK_PASSWORD='adminP4ss!' \
  conduktor-ctl conduktor token create admin quickstart)
```

`-T` matters here: without it Docker allocates a TTY and control characters end up inside
the token.

> Every command below passes its token with `-e CDK_API_KEY=...`. Don't set `CDK_USER` on
> the container alongside `CDK_API_KEY` — whatever the auth mode, the CLI refuses to run when
> both are present and exits with `Can't set both CDK_USER and CDK_API_KEY`.

## 3. Apply the platform team's resources

Setting up the cluster, the groups, the guardrails and the application boundaries is the
platform team's job. Order matters — each step references the one before it.

```bash
# Registers kafka-local and the Gateway in front of it. A cluster is itself a managed
# resource, not something configured by hand in the UI
docker compose exec -e CDK_API_KEY=$ADMIN_TOKEN conduktor-ctl \
  conduktor apply -f platform/clusters/

# website-analytics-owners (alice) and heatmap-owners (bob) will own the two
# Applications, so they have to exist first
docker compose exec -e CDK_API_KEY=$ADMIN_TOKEN conduktor-ctl \
  conduktor apply -f platform/groups/

# The seven guardrails
docker compose exec -e CDK_API_KEY=$ADMIN_TOKEN conduktor-ctl \
  conduktor apply -f platform/policies/

# Both Applications: website-analytics with its dev and prod instances, and heatmap
# with a dev instance
docker compose exec -e CDK_API_KEY=$ADMIN_TOKEN conduktor-ctl \
  conduktor apply -f platform/applications/website-analytics/ \
  -f platform/applications/heatmap/
```

Open `platform/applications/website-analytics/prod.yml` and look at what an
ApplicationInstance declares:

```yaml
apiVersion: self-serve/v1
kind: ApplicationInstance
metadata:
  application: website-analytics
  name: website-analytics-prod
spec:
  cluster: "kafka-local"
  serviceAccount: "sa-website-analytics-prod"
  policyRef:                  # <-- the guardrails
    - topic-naming
    - topic-labels
    - topic-rules-prod
    - subject-rules
    - connector-rules
  defaultCatalogVisibility: PUBLIC
  resources:                  # <-- the boundary
    - type: TOPIC
      patternType: PREFIXED
      name: "website-analytics.prod."
    - type: CONSUMER_GROUP
      patternType: PREFIXED
      name: "website-analytics.prod."
    - type: SUBJECT
      patternType: PREFIXED
      name: "website-analytics.prod."
```

An ApplicationInstance binds an application to a specific environment. `cluster` is where its
resources live. `serviceAccount` is the Kafka principal its producers and consumers
authenticate as, and Conduktor creates that principal's ACLs for everything the instance owns
or is granted. `resources` is the boundary: this application instance can do what it likes to
any topic, consumer group or subject matching `website-analytics.prod.`, and nothing at all
outside it. `policyRef` is the guardrail: every resource it applies is validated against those
policies first.

Policies and applications are now visible in Console under **Resource policies** and the
**Application Catalog**. Delegation is complete — everything from here is the application
team's work.

## 4. Apply the application teams' resources

Everything under `applications/` belongs to the teams, and they apply it with their own
credentials. No admin token is involved: alice works on website-analytics and bob on
heatmap.

### Give the team access to the Console UI

ApplicationGroups come first. An application group allows an app owner to manage UI permissions. An app group can cover every instance of its application, so it's managed with an **application API key**: a credential scoped to the application rather than to one of its instances. Only an application's owners can create one, so alice and bob each mint their own with the CLI:

```bash
WA_APP_TOKEN=$(docker compose exec -T \
  -e CDK_USER=alice@conduktor.io \
  -e CDK_PASSWORD='aliceP4ss!' \
  conduktor-ctl conduktor token create application --application=website-analytics groups-key)

docker compose exec -e CDK_API_KEY=$WA_APP_TOKEN conduktor-ctl \
  conduktor apply -f applications/website-analytics/application-groups.yml

HM_APP_TOKEN=$(docker compose exec -T \
  -e CDK_USER=bob@conduktor.io \
  -e CDK_PASSWORD='bobP4ss!' \
  conduktor-ctl conduktor token create application --application=heatmap groups-key)

docker compose exec -e CDK_API_KEY=$HM_APP_TOKEN conduktor-ctl \
  conduktor apply -f applications/heatmap/application-groups.yml
```

An application API key reads its application and manages its ApplicationGroups.

Owning an Application doesn't give its owners UI access in Console. The owners groups do
that: `website-analytics-dev-owners` for alice and `heatmap-dev-owners` for bob. Log in as
`alice@conduktor.io` / `aliceP4ss!` and you can browse website-analytics' dev topics, but not
heatmap's. The owners groups also carry `instancePermissions`:

- `applicationInstanceApiKeyManage` lets alice and bob mint instance keys, which they need next.
- `applicationInstancePermissionRequestAccess` and `applicationInstancePermissionGrantAccess`
  let them request and approve access to each other's topics in Console, which step 7 uses.

alice and bob are listed in `members` because they're local users: `externalGroups` are
matched against the groups your identity provider sends at login, and local users have none.
With SSO you'd use `externalGroups`, as `website-analytics-dev-developers` does.

### Create the topics and subjects

Kafka resources belong to one instance, so each one is applied with an **application
instance API key** for that instance. Now that the owners groups exist, alice and bob can
mint those too:

```bash
WA_DEV_TOKEN=$(docker compose exec -T \
  -e CDK_USER=alice@conduktor.io \
  -e CDK_PASSWORD='aliceP4ss!' \
  conduktor-ctl conduktor token create application-instance -i=website-analytics-dev dev-key)

WA_PROD_TOKEN=$(docker compose exec -T \
  -e CDK_USER=alice@conduktor.io \
  -e CDK_PASSWORD='aliceP4ss!' \
  conduktor-ctl conduktor token create application-instance -i=website-analytics-prod prod-key)

HM_DEV_TOKEN=$(docker compose exec -T \
  -e CDK_USER=bob@conduktor.io \
  -e CDK_PASSWORD='bobP4ss!' \
  conduktor-ctl conduktor token create application-instance -i=heatmap-dev dev-key)
```

You can also create these keys in Console, under **Application Catalog** > the application >
the instance > **API Keys** > **New API Key**.

Apply each instance's folder with its own key:

```bash
docker compose exec -e CDK_API_KEY=$WA_DEV_TOKEN conduktor-ctl \
  conduktor apply -f applications/website-analytics/dev/

docker compose exec -e CDK_API_KEY=$WA_PROD_TOKEN conduktor-ctl \
  conduktor apply -f applications/website-analytics/prod/

docker compose exec -e CDK_API_KEY=$HM_DEV_TOKEN conduktor-ctl \
  conduktor apply -f applications/heatmap/dev/
```

Every resource is checked against its instance's boundary and policies before it's created.
dev and heatmap go through cleanly. prod creates its topics and subject, but rejects one
file:

```
Could not apply resource Topic/website-analytics.prod.replay: Policies check failed:
- topic-labels: Topics must have a 'confidentiality' label set to one of: public, internal, restricted
- topic-rules-prod: Production topics need less than or equal to 12 partitions. If you need an exception, plead your case to the platform team.
Error: one or more resources could not be applied
```

That's step 5.

Because these topics belong to an Application Instance, Console links them to their owner in
the Topic Catalog. That's how another team discovers who owns a topic, and requests access
as part of a pull request rather than by asking around. It can take up to 30 seconds for
new topics to appear, depending on when the indexer last polled.

Note what the teams did **not** have to do: no ticket, no central approval, no waiting, and
no admin credentials.

## 5. Fix a rejected resource

The website-analytics team wants a topic for a replay job, and
`applications/website-analytics/prod/replay.yml` is their first attempt. Step 4 rejected it
for two reasons, one per policy. A resource that breaks several rules reports all of them at
once, each with the `errorMessage` the platform team wrote, so the developer knows both what
broke and what to do next. The CLI exits non-zero, so a pipeline stops here.

In a real repo this happens on the pull request, not on your laptop — CI runs
`conduktor apply --dry-run` and the violation shows up as a failed check before anyone
reviews the change.

To fix the error for the missing label, uncomment `confidentiality: internal` in `replay.yml` and apply
it again:

```bash
docker compose exec -e CDK_API_KEY=$WA_PROD_TOKEN conduktor-ctl \
  conduktor apply -f applications/website-analytics/prod/replay.yml
```

```
Applying resources
Could not apply resource Topic/website-analytics.prod.replay: Policies check failed:
- topic-rules-prod: Production topics need less than or equal to 12 partitions. If you need an exception, plead your case to the platform team.
Error: one or more resources could not be applied
```

The partition count is a different matter. `topic-rules-prod` caps production topics at 12,
and lowering `partitions` would pass, but the team genuinely needs 24 for the replay job.
That's not theirs to decide, which is step 6.

Try a few variations to get a feel for the guardrails:

- Rename the topic to `payments.replay` — `website-analytics-prod` doesn't own that prefix,
  so the boundary rejects it before any policy runs.
- Move the same topic to the **dev** instance, keeping 24 partitions: rename it to
  `website-analytics.dev.replay`, set the `instance` label to `dev`, and apply it with
  `$WA_DEV_TOKEN`. `topic-rules-dev` caps dev at three. Keep the `prod` name or the `prod`
  token and you hit the ownership boundary instead, before any policy runs.
- Apply `applications/website-analytics/` with an instance key. Strict application group
  security rejects every ApplicationGroup and tells you to use an application token.
- Add `topicProduce` to `website-analytics-prod-readers` and re-apply it with
  `$WA_APP_TOKEN`. `appgroup-restrictions` rejects it: production groups can only consume,
  view config and manage data quality. Application keys go through policies; only admin keys
  bypass them.

## 6. Grant a policy exception

The team makes its case for 24 partitions, and the platform team agrees. Policies are
strict rather than absolute: the escape hatch is a deliberate, auditable exception.

The resource doesn't change; its *ownership* does. It moves out of the team's folder and
into `platform/exceptions/`, where only the platform team can write. That file is already in
the repo as `platform/exceptions/website-analytics/prod/high-partition-topic.yml`, with a
label recording the ticket that authorized it.

```bash
docker compose exec -e CDK_API_KEY=$ADMIN_TOKEN conduktor-ctl \
  conduktor apply -f platform/exceptions/website-analytics/prod/high-partition-topic.yml
```

This time it succeeds. Nothing was configured to allow it. An admin token bypasses
`ResourcePolicy` validation, which is exactly why the exception has to live in a
platform-owned directory. In a GitOps repo that directory is CODEOWNED by the platform team,
so granting an exception means a reviewed pull request with the reason recorded in the diff,
not a quietly loosened policy that every other team inherits.

## 7. Share data with another team

heatmap's owner, bob, wants to build heatmaps from `website-analytics.dev.clicks`. Logged in
as bob, he can find the topic and its owner in the Topic Catalog, but heatmap doesn't own
it, so neither bob nor heatmap's service account can read it. To decode the clicks, heatmap
also needs their schema, the `website-analytics.dev.clicks-value` subject that
website-analytics registered in step 4.

Put a click on the topic as website-analytics, using its own service account. The Avro
console producer ships in the Schema Registry image, so it runs there:

```bash
docker compose exec -T schema-registry kafka-avro-console-producer \
  --bootstrap-server kafka-1:9092 --topic website-analytics.dev.clicks \
  --command-property security.protocol=SASL_PLAINTEXT \
  --command-property sasl.mechanism=PLAIN \
  --command-property 'sasl.jaas.config=org.apache.kafka.common.security.plain.PlainLoginModule required username="sa-website-analytics-dev" password="dev-secret";' \
  --reader-property schema.registry.url=http://localhost:8081 \
  --reader-property value.schema.file=/self-service/applications/website-analytics/dev/schemas/clicks-value.avsc \
  --reader-property auto.register.schemas=false \
  <<< '{"session_id":"s-42","page":"/pricing","x":412,"y":88}'
```

`auto.register.schemas=false` makes the producer serialize against the subject the team
applied through Conduktor instead of registering its own version. A record that doesn't fit
the schema, such as `"x":"left"`, fails with a `SerializationException` before it reaches
Kafka.

Then try to read it as heatmap:

```bash
docker compose exec -T schema-registry kafka-avro-console-consumer \
  --bootstrap-server kafka-1:9092 --topic website-analytics.dev.clicks \
  --group heatmap.dev.clicks-reader --from-beginning --max-messages 1 \
  --command-property security.protocol=SASL_PLAINTEXT \
  --command-property sasl.mechanism=PLAIN \
  --command-property 'sasl.jaas.config=org.apache.kafka.common.security.plain.PlainLoginModule required username="sa-heatmap-dev" password="heatmap-dev-secret";' \
  --formatter-property schema.registry.url=http://localhost:8081
```

```
ERROR Error processing message, terminating consumer process:
org.apache.kafka.common.errors.TopicAuthorizationException: Not authorized to access topics: [website-analytics.dev.clicks]
```

The consumer group is fine — heatmap owns the `heatmap.dev.` prefix — but the topic isn't
heatmap's to read.

Access is website-analytics' decision, not the platform team's: they own the topic, so they
own the grant. Sharing data means sharing its schema too, so heatmap gets two grants: one for
the topic and one for its subject. There are two ways to give the topic grant. Pick one; both
end in the same `ApplicationInstancePermission`.

**Option A: request and approve in Console.** The owners ApplicationGroups from step 4
carry two instance permissions. `applicationInstancePermissionRequestAccess` lets bob ask
for access on heatmap-dev's behalf, and `applicationInstancePermissionGrantAccess` lets
alice approve requests for website-analytics-dev's topics.

1. Log in as `bob@conduktor.io` / `bobP4ss!`. In the **Topic Catalog**, open
   `website-analytics.dev.clicks` and request **Read** access for `heatmap-dev`.
2. Log in as `alice@conduktor.io` / `aliceP4ss!`. In the **Application Catalog**, open
   **Website Analytics**, go to the **Access requests** tab and approve bob's request.

Console creates the `ApplicationInstancePermission` for you:
`conduktor get ApplicationInstancePermission` lists it, named after the request. Neither of
them can do the other's half: bob can't approve requests for website-analytics' topics, and
alice can't request access on heatmap's behalf.

Access requests in the Topic Catalog cover topics. Grant the subject with the second
resource from option B.

**Option B: grant through GitOps.** Add one grant for the topic and one for its subject to
`applications/website-analytics/dev/instance-permissions.yml`. If you took option A, leave out
the first one:

```bash
cat >> applications/website-analytics/dev/instance-permissions.yml <<'EOF'
---
apiVersion: self-serve/v1
kind: ApplicationInstancePermission
metadata:
  application: website-analytics
  appInstance: website-analytics-dev
  name: website-analytics-dev-clicks-to-heatmap-dev
spec:
  resource:
    type: TOPIC
    name: "website-analytics.dev.clicks"
    patternType: LITERAL
  serviceAccountPermission: READ # ACLs for sa-heatmap-dev on Kafka
  userPermission: READ           # heatmap-dev's ApplicationGroups can read it in the Console UI
  grantedTo: "heatmap-dev"       # the other team's ApplicationInstance
---
apiVersion: self-serve/v1
kind: ApplicationInstancePermission
metadata:
  application: website-analytics
  appInstance: website-analytics-dev
  name: website-analytics-dev-clicks-schema-to-heatmap-dev
spec:
  resource:
    type: SUBJECT
    name: "website-analytics.dev.clicks-value"
    patternType: LITERAL
  serviceAccountPermission: READ # Schema Registry access for sa-heatmap-dev, where Conduktor manages it
  userPermission: READ           # heatmap-dev's ApplicationGroups can view the schema in Console
  grantedTo: "heatmap-dev"
EOF
```

Then apply them as website-analytics, with alice's key for its dev instance from step 4 — no
admin token involved:

```bash
docker compose exec -e CDK_API_KEY=$WA_DEV_TOKEN conduktor-ctl \
  conduktor apply -f applications/website-analytics/dev/instance-permissions.yml
```

Whichever option you picked, run the consumer again and the click comes through, decoded
with the clicks schema:

```
{"session_id":"s-42","page":"/pricing","x":412,"y":88}
Processed a total of 1 messages
```

Conduktor gave `sa-heatmap-dev` READ and DESCRIBE_CONFIGS ACLs on that one topic, and nothing
else. Log in as `bob@conduktor.io` / `bobP4ss!` and he can now read the topic's messages and
view its schema in Console too. `userPermission: READ` gives the grants to heatmap-dev's
ApplicationGroups, and bob is in `heatmap-dev-owners`, which holds `topicConsume` and
`subjectView` on whatever heatmap-dev is granted.

A topic grant already carries an implicit grant on the subjects that start with the topic's
name, so `website-analytics.dev.clicks-value` would be covered without the second resource.
Granting the subject explicitly keeps the record complete: the file names everything heatmap
reads, and the grant still holds if the schema ever moves to a subject that isn't named after
the topic. On the service account side, Kafka has no ACLs for subjects and the quick start's
Schema Registry has no authentication, so `serviceAccountPermission` changes nothing here.
Where Conduktor manages Schema Registry permissions, such as Confluent role bindings, it
becomes read access to the subject for `sa-heatmap-dev`.

A grant can only cover what the granting instance owns. Point `resource.name` at
`heatmap.dev.tiles`, or at a topic or subject outside `website-analytics.dev.`, and the apply
is rejected. `spec` is immutable, so to change a grant, delete it and apply a new one;
deleting it revokes the access.

In a real repo, heatmap opens a pull request that adds these grants to website-analytics'
folder, and website-analytics' CODEOWNERS approve it. The record of who can read the topic,
and who agreed to it, is the file and its history. The two options combine: a request raised
in Console has a **GitOps (YAML)** tab with the matching file, and applying it marks the
request approved.

## 8. Tear down

```bash
./stop.sh
```

---

## A note on dev and prod

The stack runs one Kafka cluster, so `website-analytics-dev` and `website-analytics-prod`
are two application instances on that single cluster, separated by topic prefix
(`website-analytics.dev.` and `website-analytics.prod.`). In production these would
normally be instances on genuinely separate clusters. Everything else — ownership,
boundaries, policies, permissions — works exactly the same way.

The stack also runs Conduktor Gateway, registered in `platform/clusters/gateway.yml`. The
quick start doesn't use it; it's there if you want to experiment with
[interceptors](https://docs.conduktor.io/guide/reference/gateway-reference) afterwards.

## Taking this to production

This repo is deliberately a quick start: no CI/CD, no state management, no secret
handling. For a real rollout start from
[conduktor/self-service-template](https://github.com/conduktor/self-service-template),
which uses the same `platform/` and `applications/` layout and adds GitHub Actions
workflows scoped by token type, CODEOWNERS-based review, per-instance state isolation and
OIDC-federated credentials.

## Learn more

- [Self-service concepts](https://docs.conduktor.io/guide/conduktor-concepts/self-service)
- [Self-service resource reference](https://docs.conduktor.io/guide/reference/self-service-reference)
- [Conduktor CLI](https://docs.conduktor.io/guide/conduktor-in-production/automate/cli-automation)
