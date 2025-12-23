# Dynamic Partitions Demo - Multi-Tenant Cloud Security Monitoring

This demo showcases a multi-tenant cloud security monitoring system inspired by [Native Security](https://native.security/). It demonstrates:

- **Asset Factories**: Programmatically generating identical pipelines for multiple customers
- **Dynamic Partitions**: Processing variable numbers of files (20, 50, 100+) per pipeline run
- **Multi-Tenancy Patterns**: Isolated data pipelines for SaaS applications
- **Demo Mode**: Local testing without AWS or MongoDB dependencies

## Use Case

A cloud security company monitors customers' AWS environments by:
1. Fetching AWS resources (EC2, S3, RDS, etc.) via API calls
2. Extracting metadata and configurations from resource files
3. Analyzing data for security vulnerabilities and compliance
4. Loading results into MongoDB for reporting

Each customer gets the same pipeline, but the number of resource files varies per scan (sometimes 20 files, sometimes 100+).

## Architecture

### Asset Factory Pattern

The `create_customer_pipeline()` function generates a complete 4-asset pipeline for each customer:

```
fetch_aws_resources → extract_resource_metadata → transform_security_data → load_to_mongodb
                      (dynamically partitioned)    (dynamically partitioned)   (dynamically partitioned)
```

Currently configured for 3 customers:
- `acme_corp`
- `globex_inc`
- `initech`

### Dynamic Partitions

Three assets use dynamic partitions to process variable numbers of resource files:
- Partition keys are added at runtime as new files are discovered
- Each partition represents one resource scan file
- Sensors detect new files and create partitions automatically

### Demo Mode

All pipelines run in `demo_mode=True` by default:
- Generates mock AWS resource data
- Simulates security analysis
- Logs MongoDB writes instead of executing them
- No external dependencies required for local testing

### Resources

This demo showcases two types of resources built with `ConfigurableResource`:

#### AWS Resources (Customer-Specific)

Each customer has their own `AWSResource` configured with:
- **IAM Role ARN**: Role to assume in customer's AWS account
- **External ID**: Secure token for cross-account access
- **Regions**: AWS regions to scan (varies per customer)
- **Session Duration**: STS session length

Examples:
- **acme_corp**: Scans 3 regions (us-east-1, us-west-2, eu-west-1), global operations
- **globex_inc**: Scans 2 regions (us-east-1, us-west-1), US-only
- **initech**: Scans 1 region (us-east-2), single-region deployment

In production, each resource would:
1. Use AWS STS to assume the IAM role in customer's account
2. Create temporary credentials (AccessKeyId, SecretAccessKey, SessionToken)
3. Execute AWS API calls (EC2, S3, RDS) using those credentials

In demo mode, resources log what would be executed without making real AWS calls.

#### MongoDB Resource (Shared)

A shared `MongoDBResource` provides database connectivity:
- **Demo Mode**: Logs all operations without connecting to MongoDB
- **Production Mode**: Connects to real MongoDB instance
- **Multi-Tenant**: Each customer writes to their own collection
- **Type Safe**: Configuration validated with Pydantic

These resources demonstrate best practices for external system integrations in multi-tenant Dagster applications.

## Getting started

### Installing dependencies

**Option 1: uv**

Ensure [`uv`](https://docs.astral.sh/uv/) is installed following their [official documentation](https://docs.astral.sh/uv/getting-started/installation/).

Create a virtual environment, and install the required dependencies using _sync_:

```bash
uv sync
```

Then, activate the virtual environment:

| OS | Command |
| --- | --- |
| MacOS | ```source .venv/bin/activate``` |
| Windows | ```.venv\Scripts\activate``` |

**Option 2: pip**

Install the python dependencies with [pip](https://pypi.org/project/pip/):

```bash
python3 -m venv .venv
```

Then activate the virtual environment:

| OS | Command |
| --- | --- |
| MacOS | ```source .venv/bin/activate``` |
| Windows | ```.venv\Scripts\activate``` |

Install the required dependencies:

```bash
pip install -e ".[dev]"
```

### Running Dagster

Start the Dagster UI web server:

```bash
dg dev
```

Open http://localhost:3000 in your browser to see the project.

## Quick Start Demo

### Step 1: Start Dagster

```bash
uv run dg dev
```

Open http://localhost:3000 in your browser.

### Step 2: Add Dynamic Partitions

The `sample_data/` directory contains realistic AWS resource scan files for each customer. To demo dynamic partitions:

1. Navigate to **Deployment** → **Dynamic Partitions** in the UI
2. Find `acme_corp_aws_resource_files` in the list
3. Click **Add partition** and add these keys:
   - `resource_scan_001.json`
   - `resource_scan_002.json`
   - `resource_scan_003.json`
4. Repeat for `globex_inc_aws_resource_files`:
   - `resource_scan_001.json`
   - `resource_scan_002.json`
5. Repeat for `initech_aws_resource_files`:
   - `resource_scan_001.json`

### Step 3: Materialize Assets

1. Go to **Assets** → **customers/acme_corp**
2. Select the partitioned assets (extract, transform, load)
3. Click **Materialize selected**
4. Choose specific partitions or **All partitions**
5. Watch the pipeline process each partition independently!

### Step 4: View Results

- Check the **Runs** tab to see partition-specific execution logs
- Each partition processes in parallel
- MongoDB resource logs show what data would be written (in demo mode)
- Security findings vary per region/file

## Using Dynamic Partitions

### Viewing Assets

1. Start the Dagster UI: `dg dev`
2. Navigate to **Assets** in the left sidebar
3. Filter by customer (e.g., `customers/acme_corp`)
4. Notice the partitioned assets (extract, transform, load)

### Sample Data Files

The `sample_data/` directory contains realistic AWS resource scan files:

- **acme_corp**: 3 files covering us-east-1, us-west-2, and eu-west-1 regions
  - Mix of security findings (high, medium, low severity)
  - Compliance scores: 78%, 65%, 95%
- **globex_inc**: 2 files with various security issues
  - Includes critical findings (publicly accessible buckets, hardcoded secrets)
  - Compliance scores: 42%, 55%
- **initech**: 1 file showing well-secured infrastructure
  - Minimal security findings
  - Compliance score: 88%

Each file contains realistic AWS resource data (EC2, S3, RDS, Lambda) with security findings.

### Adding Partitions Manually

To simulate new resource files being discovered:

1. Go to **Deployment** → **Dynamic Partitions**
2. Find a customer's partition definition (e.g., `acme_corp_aws_resource_files`)
3. Click **Add partition**
4. Enter partition keys matching the filenames in `sample_data/<customer>/`:
   - `resource_scan_001.json`
   - `resource_scan_002.json`
   - `resource_scan_003.json`
5. Go back to **Assets** and materialize the partitioned assets
6. Each partition will process independently

### Adding Partitions Programmatically

Use the Dagster Python API:

```python
from dagster import DagsterInstance

instance = DagsterInstance.get()
instance.add_dynamic_partitions(
    partitions_def_name="acme_corp_aws_resource_files",
    partition_keys=["resource_scan_1.json", "resource_scan_2.json"]
)
```

### Sensor Behavior

The `<customer>_new_files_sensor` would normally:
- Monitor a directory for new `.json` files
- Automatically add new files as partitions
- Trigger runs for each new partition

In demo mode, sensors don't auto-create files to avoid clutter. To enable production mode:

1. Edit `src/dynamic_partitions_demo/defs/customer_pipelines.py`
2. Change `demo_mode=True` to `demo_mode=False`
3. Set up AWS credentials and MongoDB connection
4. Create data directories: `/data/<customer>/resource_scans/`

## Key Files

- `src/dynamic_partitions_demo/assets.py` - Asset factory and pipeline logic
- `src/dynamic_partitions_demo/resources.py` - MongoDB resource using ConfigurableResource
- `src/dynamic_partitions_demo/defs/customer_pipelines.py` - Customer instantiation
- `src/dynamic_partitions_demo/definitions.py` - Auto-loading entry point
- `sample_data/` - Realistic AWS resource scan files for demo

## Adding More Customers

To add a new customer, edit `customer_pipelines.py`:

```python
# 1. Create customer-specific AWS resource
new_customer_aws = AWSResource(
    customer_name="new_customer",
    role_arn="arn:aws:iam::444444444444:role/SecurityScanner",
    external_id="new_customer_token_xyz",
    regions=["us-west-2"],
    demo_mode=True
)

# 2. Add to Definitions.merge()
defs = Definitions.merge(
    create_customer_pipeline("acme_corp", acme_corp_aws, mongodb_resource, demo_mode=True),
    create_customer_pipeline("globex_inc", globex_inc_aws, mongodb_resource, demo_mode=True),
    create_customer_pipeline("initech", initech_aws, mongodb_resource, demo_mode=True),
    create_customer_pipeline("new_customer", new_customer_aws, mongodb_resource, demo_mode=True),
)
```

Each customer gets:
- Isolated assets and sensors
- Customer-specific AWS resource (their AWS account configuration)
- Dedicated dynamic partitions
- Shared MongoDB resource (writes to customer-specific collection)

## Learn more

To learn more about this template and Dagster in general:

- [Dagster Documentation](https://docs.dagster.io/)
- [Dagster Asset Factories](https://docs.dagster.io/guides/build/assets/creating-asset-factories)
- [Dynamic Partitions](https://docs.dagster.io/concepts/partitions-schedules-sensors/partitions#dynamic-partitions)
- [Dagster University](https://courses.dagster.io/)
- [Dagster Slack Community](https://dagster.io/slack)
