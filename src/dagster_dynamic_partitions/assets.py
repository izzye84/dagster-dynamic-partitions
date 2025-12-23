"""
Multi-tenant AWS resource ingestion pipeline for cloud security monitoring.

This module demonstrates:
- Asset factories for generating customer-specific pipelines
- Dynamic partitions for processing variable numbers of files
- Demo mode for local testing without AWS/MongoDB access
"""

from pathlib import Path
from typing import Any

from dagster import (
    AssetExecutionContext,
    AssetKey,
    DynamicPartitionsDefinition,
    Definitions,
    SensorEvaluationContext,
    SensorResult,
    RunRequest,
    asset,
    sensor,
)

from dagster_dynamic_partitions.resources import MongoDBResource, AWSResource


def create_customer_pipeline(
    customer_name: str,
    aws_resource: AWSResource,
    mongodb_resource: MongoDBResource,
    demo_mode: bool = True
) -> Definitions:
    """
    Asset factory that creates a complete pipeline for a specific customer.

    The pipeline:
    1. Fetches AWS resources from customer's cloud environment
    2. Extracts metadata and configurations
    3. Transforms and validates the data
    4. Loads into MongoDB for security analysis

    Args:
        customer_name: Unique identifier for the customer (e.g., "acme_corp")
        demo_mode: If True, generates mock data instead of calling real AWS/MongoDB

    Returns:
        Definitions containing all assets and sensors for this customer
    """

    # Create customer-specific dynamic partitions for file processing
    files_partitions_def = DynamicPartitionsDefinition(
        name=f"{customer_name}_aws_resource_files"
    )

    # Create resource key for this customer's AWS resource
    aws_resource_key = f"{customer_name}_aws"

    @asset(
        name=f"{customer_name}_fetch_aws_resources",
        key_prefix=["customers", customer_name],
        kinds={"aws", "api"},
        group_name=f"{customer_name}_pipeline",
        metadata={
            "customer": customer_name,
            "demo_mode": demo_mode,
        },
        required_resource_keys={aws_resource_key}
    )
    def fetch_aws_resources(context: AssetExecutionContext) -> dict[str, Any]:
        """
        Fetch AWS resources from customer's cloud environment via API.

        Uses customer-specific AWSResource to:
        - Assume IAM role in customer's AWS account
        - Query EC2, S3, RDS resources across configured regions
        - Return comprehensive resource inventory

        In demo mode: Returns mock data showing what would be fetched
        In production: Actually connects to customer's AWS account
        """
        # Get customer-specific AWS resource
        aws = getattr(context.resources, aws_resource_key)

        context.log.info(f"Fetching AWS resources for {customer_name}")

        # Fetch resources from each configured region
        all_resources = {
            "customer": customer_name,
            "regions_scanned": aws.regions,
            "ec2_instances": [],
            "s3_buckets": [],
            "rds_instances": [],
        }

        # Scan each region for EC2 and RDS resources
        for region in aws.regions:
            context.log.info(f"Scanning region: {region}")

            # Fetch EC2 instances
            ec2_instances = aws.list_ec2_instances(region=region, context=context)
            all_resources["ec2_instances"].extend(ec2_instances)

            # Fetch RDS instances
            rds_instances = aws.list_rds_instances(region=region, context=context)
            all_resources["rds_instances"].extend(rds_instances)

        # Fetch S3 buckets (global, not region-specific)
        s3_buckets = aws.list_s3_buckets(context=context)
        all_resources["s3_buckets"] = s3_buckets

        context.log.info(
            f"Discovered {len(all_resources['ec2_instances'])} EC2 instances, "
            f"{len(all_resources['s3_buckets'])} S3 buckets, "
            f"{len(all_resources['rds_instances'])} RDS instances"
        )

        return all_resources

    @asset(
        name=f"{customer_name}_extract_resource_metadata",
        key_prefix=["customers", customer_name],
        partitions_def=files_partitions_def,
        kinds={"python", "json"},
        group_name=f"{customer_name}_pipeline",
        deps=[AssetKey(["customers", customer_name, f"{customer_name}_fetch_aws_resources"])],
        metadata={
            "customer": customer_name,
            "demo_mode": demo_mode,
        }
    )
    def extract_resource_metadata(context: AssetExecutionContext) -> dict[str, Any]:
        """
        Extract detailed metadata and configurations from each resource file.

        This asset is dynamically partitioned - each partition represents one resource file.
        The number of files can vary: sometimes 20, sometimes 50, sometimes 100+.

        In production: Parses actual resource configuration files
        In demo mode: Returns mock metadata for the partition
        """
        partition_key = context.partition_key

        if demo_mode:
            # Mock metadata extraction
            mock_metadata = {
                "file": partition_key,
                "customer": customer_name,
                "resources_processed": 15,
                "configurations": {
                    "security_groups": ["sg-001", "sg-002"],
                    "iam_roles": ["role-admin", "role-readonly"],
                    "encryption_enabled": True,
                    "public_access": False,
                },
                "vulnerabilities_found": 2,
                "compliance_score": 85,
            }
            context.log.info(
                f"[DEMO MODE] Extracted metadata from {partition_key} for {customer_name}"
            )
            return mock_metadata
        else:
            # Production: Parse actual resource file
            # file_path = f"/data/{customer_name}/{partition_key}"
            # with open(file_path) as f:
            #     resource_data = json.load(f)
            context.log.info(f"Extracting metadata from {partition_key}")
            pass

    @asset(
        name=f"{customer_name}_transform_security_data",
        key_prefix=["customers", customer_name],
        partitions_def=files_partitions_def,
        kinds={"python", "security"},
        group_name=f"{customer_name}_pipeline",
        deps=[AssetKey(["customers", customer_name, f"{customer_name}_extract_resource_metadata"])],
        metadata={
            "customer": customer_name,
            "demo_mode": demo_mode,
        }
    )
    def transform_security_data(context: AssetExecutionContext) -> dict[str, Any]:
        """
        Transform and enrich resource metadata for security analysis.

        Applies security policies, calculates risk scores, and prepares data
        for storage in MongoDB.
        """
        partition_key = context.partition_key

        if demo_mode:
            # Mock transformation
            transformed_data = {
                "file": partition_key,
                "customer": customer_name,
                "risk_score": 7.5,
                "security_findings": [
                    {"severity": "HIGH", "finding": "Unencrypted S3 bucket"},
                    {"severity": "MEDIUM", "finding": "Overly permissive security group"},
                ],
                "recommendations": [
                    "Enable S3 bucket encryption",
                    "Review security group rules",
                ],
                "processed_at": "2025-12-22T00:00:00Z",
            }
            context.log.info(
                f"[DEMO MODE] Transformed security data for {partition_key}"
            )
            return transformed_data
        else:
            # Production: Apply real security analysis
            context.log.info(f"Transforming security data for {partition_key}")
            pass

    @asset(
        name=f"{customer_name}_load_to_mongodb",
        key_prefix=["customers", customer_name],
        partitions_def=files_partitions_def,
        kinds={"mongodb", "database"},
        group_name=f"{customer_name}_pipeline",
        deps=[AssetKey(["customers", customer_name, f"{customer_name}_transform_security_data"])],
        metadata={
            "customer": customer_name,
            "demo_mode": demo_mode,
        }
    )
    def load_to_mongodb(context: AssetExecutionContext, mongodb: MongoDBResource) -> None:
        """
        Load transformed security data into MongoDB for analysis and reporting.

        Uses MongoDBResource to write data to customer-specific collection.
        In demo mode: Logs operations without connecting to database
        In production: Writes to real MongoDB instance
        """
        partition_key = context.partition_key
        collection_name = f"{customer_name}_security_data"

        # Create a mock security document to store
        security_document = {
            "file": partition_key,
            "customer": customer_name,
            "risk_score": 7.5,
            "security_findings": [
                {"severity": "HIGH", "finding": "Unencrypted S3 bucket"},
                {"severity": "MEDIUM", "finding": "Overly permissive security group"},
            ],
            "recommendations": [
                "Enable S3 bucket encryption",
                "Review security group rules",
            ],
            "processed_at": "2025-12-22T00:00:00Z",
            "metadata": {
                "partition_key": partition_key,
                "pipeline": f"{customer_name}_pipeline",
            }
        }

        # Use MongoDB resource to insert the document
        mongodb.insert_one(
            collection_name=collection_name,
            document=security_document,
            context=context
        )

        context.log.info(
            f"Loaded security data for {partition_key} to collection '{collection_name}'"
        )

    @sensor(
        name=f"{customer_name}_new_files_sensor",
        minimum_interval_seconds=30,
    )
    def detect_new_resource_files(context: SensorEvaluationContext):
        """
        Sensor that detects new AWS resource files and adds them as dynamic partitions.

        In production: Monitors S3 bucket or filesystem for new resource scan files
        In demo mode: Simulates discovering new files periodically
        """
        if demo_mode:
            # In demo mode, check a mock directory
            data_dir = Path(f"/tmp/native_security_demo/{customer_name}")
            data_dir.mkdir(parents=True, exist_ok=True)

            # For demo purposes, we'll just log that we're checking
            context.log.info(
                f"[DEMO MODE] Checking for new files for {customer_name}. "
                f"To add partitions manually, use: "
                f"context.instance.add_dynamic_partitions('{customer_name}_aws_resource_files', ['file_name.json'])"
            )

            # Don't automatically create files in demo mode to avoid clutter
            return SensorResult(skip_reason="Demo mode - no new files detected")
        else:
            # Production: Check for real new files
            data_dir = Path(f"/data/{customer_name}/resource_scans")

            if not data_dir.exists():
                return SensorResult(skip_reason=f"Data directory {data_dir} does not exist")

            # Find files that aren't yet partitions
            existing_files = [f.name for f in data_dir.glob("*.json")]
            new_files = [
                f for f in existing_files
                if not files_partitions_def.has_partition_key(
                    f, dynamic_partitions_store=context.instance
                )
            ]

            if new_files:
                context.log.info(f"Found {len(new_files)} new files for {customer_name}")
                return SensorResult(
                    run_requests=[
                        RunRequest(partition_key=f) for f in new_files
                    ],
                    dynamic_partitions_requests=[
                        files_partitions_def.build_add_request(new_files)
                    ],
                )

            return SensorResult(skip_reason="No new files detected")

    return Definitions(
        assets=[
            fetch_aws_resources,
            extract_resource_metadata,
            transform_security_data,
            load_to_mongodb,
        ],
        sensors=[detect_new_resource_files],
        resources={
            f"{customer_name}_aws": aws_resource,
            "mongodb": mongodb_resource,
        },
    )
