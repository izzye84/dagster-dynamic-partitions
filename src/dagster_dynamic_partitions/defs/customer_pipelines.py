"""
Multi-tenant customer pipelines for cloud security monitoring.

This module creates pipelines for multiple customers using asset factories.
Each customer has their own AWS resource configuration (account, regions, role).
The Definitions objects are automatically discovered by load_from_defs_folder.
"""

from dagster import Definitions

from dagster_dynamic_partitions.assets import create_customer_pipeline
from dagster_dynamic_partitions.resources import AWSResource, MongoDBResource


# Create shared MongoDB resource (used by all customers)
# In demo mode, this will log operations without connecting to database
mongodb_resource = MongoDBResource(
    connection_string="mongodb://localhost:27017",
    database_name="native_security",
    demo_mode=True  # Set to False for production use
)

# Create customer-specific AWS resources
# Each customer has their own AWS account, IAM role, and regions to scan
# This demonstrates how to configure multi-tenant access to customer AWS accounts

acme_corp_aws = AWSResource(
    customer_name="acme_corp",
    role_arn="arn:aws:iam::111111111111:role/NativeSecurityScanner",
    external_id="acme_corp_external_id_xyz123",
    regions=["us-east-1", "us-west-2", "eu-west-1"],  # Acme operates globally
    session_duration=3600,
    demo_mode=True
)

globex_inc_aws = AWSResource(
    customer_name="globex_inc",
    role_arn="arn:aws:iam::222222222222:role/SecurityAuditRole",
    external_id="globex_inc_secure_token_abc456",
    regions=["us-east-1", "us-west-1"],  # Globex is US-only
    session_duration=7200,  # Longer session for complex scans
    demo_mode=True
)

initech_aws = AWSResource(
    customer_name="initech",
    role_arn="arn:aws:iam::333333333333:role/CloudSecurityScanner",
    external_id="initech_verification_token_def789",
    regions=["us-east-2"],  # Initech operates in single region
    session_duration=3600,
    demo_mode=True
)

# Create pipelines for 3 customers using the asset factory and merge them
# Each customer gets:
# - The same pipeline structure (fetch → extract → transform → load)
# - Customer-specific AWS resource (their own AWS account access)
# - Shared MongoDB resource (different collections per customer)
defs = Definitions.merge(
    create_customer_pipeline(
        "acme_corp",
        aws_resource=acme_corp_aws,
        mongodb_resource=mongodb_resource,
        demo_mode=True
    ),
    create_customer_pipeline(
        "globex_inc",
        aws_resource=globex_inc_aws,
        mongodb_resource=mongodb_resource,
        demo_mode=True
    ),
    create_customer_pipeline(
        "initech",
        aws_resource=initech_aws,
        mongodb_resource=mongodb_resource,
        demo_mode=True
    ),
)
