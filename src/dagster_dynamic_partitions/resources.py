"""
Resources for cloud security monitoring pipeline.

This module provides:
- MongoDBResource: Database storage for security data
- AWSResource: Customer-specific AWS account connections

Both resources support demo mode (mock operations) and production mode (real connections).
"""

from typing import Any, Optional

from dagster import ConfigurableResource, InitResourceContext
from pydantic import Field


class MongoDBResource(ConfigurableResource):
    """
    MongoDB resource for storing cloud security data.

    In demo mode: Logs operations without connecting to database
    In production: Connects to real MongoDB instance

    Example configuration:
        mongodb_resource = MongoDBResource(
            connection_string="mongodb://localhost:27017",
            database_name="native_security",
            demo_mode=True
        )
    """

    connection_string: str = Field(
        description="MongoDB connection string (e.g., mongodb://localhost:27017 or MongoDB Atlas URI)"
    )
    database_name: str = Field(
        default="native_security",
        description="Name of the database to use"
    )
    demo_mode: bool = Field(
        default=True,
        description="If True, mock all operations without connecting to MongoDB"
    )

    def get_client(self):
        """
        Get MongoDB client connection.

        In demo mode: Returns None (no actual connection)
        In production: Returns pymongo MongoClient instance
        """
        if self.demo_mode:
            return None
        else:
            # In production, import and use real pymongo
            try:
                from pymongo import MongoClient
                return MongoClient(self.connection_string)
            except ImportError:
                raise ImportError(
                    "pymongo is required for production mode. "
                    "Install with: pip install pymongo"
                )

    def get_database(self):
        """Get database handle."""
        if self.demo_mode:
            return None
        else:
            client = self.get_client()
            return client[self.database_name]

    def insert_one(
        self,
        collection_name: str,
        document: dict[str, Any],
        context: Optional[InitResourceContext] = None
    ) -> Optional[str]:
        """
        Insert a single document into a collection.

        Args:
            collection_name: Name of the collection
            document: Document to insert
            context: Optional execution context for logging

        Returns:
            Inserted document ID (in production) or None (in demo mode)
        """
        if self.demo_mode:
            log_msg = (
                f"[DEMO MODE] Would insert document into collection '{collection_name}': "
                f"{document}"
            )
            if context:
                context.log.info(log_msg)
            return None
        else:
            db = self.get_database()
            collection = db[collection_name]
            result = collection.insert_one(document)
            if context:
                context.log.info(
                    f"Inserted document with ID {result.inserted_id} into {collection_name}"
                )
            return str(result.inserted_id)

    def insert_many(
        self,
        collection_name: str,
        documents: list[dict[str, Any]],
        context: Optional[InitResourceContext] = None
    ) -> Optional[list[str]]:
        """
        Insert multiple documents into a collection.

        Args:
            collection_name: Name of the collection
            documents: List of documents to insert
            context: Optional execution context for logging

        Returns:
            List of inserted document IDs (in production) or None (in demo mode)
        """
        if self.demo_mode:
            log_msg = (
                f"[DEMO MODE] Would insert {len(documents)} documents into "
                f"collection '{collection_name}'"
            )
            if context:
                context.log.info(log_msg)
            return None
        else:
            db = self.get_database()
            collection = db[collection_name]
            result = collection.insert_many(documents)
            if context:
                context.log.info(
                    f"Inserted {len(result.inserted_ids)} documents into {collection_name}"
                )
            return [str(id) for id in result.inserted_ids]

    def find_one(
        self,
        collection_name: str,
        query: dict[str, Any],
        context: Optional[InitResourceContext] = None
    ) -> Optional[dict[str, Any]]:
        """
        Find a single document matching the query.

        Args:
            collection_name: Name of the collection
            query: Query filter
            context: Optional execution context for logging

        Returns:
            Matching document or None
        """
        if self.demo_mode:
            log_msg = (
                f"[DEMO MODE] Would query collection '{collection_name}' with: {query}"
            )
            if context:
                context.log.info(log_msg)
            return {"demo": "data"}
        else:
            db = self.get_database()
            collection = db[collection_name]
            result = collection.find_one(query)
            if context:
                context.log.info(f"Queried {collection_name} with {query}")
            return result

    def update_one(
        self,
        collection_name: str,
        query: dict[str, Any],
        update: dict[str, Any],
        context: Optional[InitResourceContext] = None
    ) -> int:
        """
        Update a single document matching the query.

        Args:
            collection_name: Name of the collection
            query: Query filter to find document
            update: Update operations to apply
            context: Optional execution context for logging

        Returns:
            Number of documents modified
        """
        if self.demo_mode:
            log_msg = (
                f"[DEMO MODE] Would update document in '{collection_name}' "
                f"matching {query} with {update}"
            )
            if context:
                context.log.info(log_msg)
            return 0
        else:
            db = self.get_database()
            collection = db[collection_name]
            result = collection.update_one(query, update)
            if context:
                context.log.info(
                    f"Updated {result.modified_count} documents in {collection_name}"
                )
            return result.modified_count


class AWSResource(ConfigurableResource):
    """
    AWS resource for connecting to customer-specific AWS accounts.

    In multi-tenant scenarios, each customer has their own AWS account.
    This resource demonstrates how to configure customer-specific AWS access.

    Common patterns:
    1. IAM Role Assumption: Assume a role in the customer's AWS account
    2. Cross-Account Access: Use external ID for secure cross-account access
    3. Regional Configuration: Connect to customer-specific regions

    Example configuration:
        aws_resource = AWSResource(
            customer_name="acme_corp",
            role_arn="arn:aws:iam::123456789012:role/NativeSecurityScanner",
            external_id="acme_corp_external_id_xyz",
            regions=["us-east-1", "us-west-2"],
            demo_mode=True
        )
    """

    customer_name: str = Field(
        description="Customer identifier for logging and tracking"
    )
    role_arn: Optional[str] = Field(
        default=None,
        description="IAM role ARN to assume in customer's AWS account (e.g., arn:aws:iam::123456789012:role/ScannerRole)"
    )
    external_id: Optional[str] = Field(
        default=None,
        description="External ID for secure cross-account role assumption"
    )
    regions: list[str] = Field(
        default=["us-east-1"],
        description="AWS regions to scan for this customer"
    )
    session_duration: int = Field(
        default=3600,
        description="STS session duration in seconds (for role assumption)"
    )
    demo_mode: bool = Field(
        default=True,
        description="If True, mock all operations without connecting to AWS"
    )

    def get_session(self):
        """
        Get boto3 session for the customer's AWS account.

        In production, this would:
        1. Assume the role in customer's account using STS
        2. Create a session with temporary credentials
        3. Return session scoped to customer's AWS account

        In demo mode: Returns None (no actual connection)
        """
        if self.demo_mode:
            return None
        else:
            try:
                import boto3

                # Use STS to assume role in customer's AWS account
                sts_client = boto3.client('sts')

                assume_role_params = {
                    'RoleArn': self.role_arn,
                    'RoleSessionName': f'native-security-{self.customer_name}',
                    'DurationSeconds': self.session_duration,
                }

                # Add external ID if provided (required for secure cross-account access)
                if self.external_id:
                    assume_role_params['ExternalId'] = self.external_id

                response = sts_client.assume_role(**assume_role_params)

                # Create session with temporary credentials
                credentials = response['Credentials']
                session = boto3.Session(
                    aws_access_key_id=credentials['AccessKeyId'],
                    aws_secret_access_key=credentials['SecretAccessKey'],
                    aws_session_token=credentials['SessionToken']
                )

                return session
            except ImportError:
                raise ImportError(
                    "boto3 is required for production mode. "
                    "Install with: pip install boto3"
                )

    def list_ec2_instances(
        self,
        region: str,
        context: Optional[InitResourceContext] = None
    ) -> list[dict[str, Any]]:
        """
        List EC2 instances in the customer's AWS account.

        Args:
            region: AWS region to query
            context: Optional execution context for logging

        Returns:
            List of EC2 instance metadata
        """
        if self.demo_mode:
            log_msg = (
                f"[DEMO MODE] Would list EC2 instances for {self.customer_name} "
                f"in region {region}"
            )
            if self.role_arn:
                log_msg += f"\n  - Would assume role: {self.role_arn}"
            if self.external_id:
                log_msg += f"\n  - Using external ID: {self.external_id[:8]}..."

            if context:
                context.log.info(log_msg)

            # Return mock data
            return [
                {"instance_id": f"i-{self.customer_name}-001", "type": "t3.medium", "state": "running"},
                {"instance_id": f"i-{self.customer_name}-002", "type": "t3.large", "state": "running"},
            ]
        else:
            session = self.get_session()
            ec2_client = session.client('ec2', region_name=region)
            response = ec2_client.describe_instances()

            instances = []
            for reservation in response['Reservations']:
                for instance in reservation['Instances']:
                    instances.append({
                        'instance_id': instance['InstanceId'],
                        'type': instance['InstanceType'],
                        'state': instance['State']['Name'],
                    })

            if context:
                context.log.info(
                    f"Listed {len(instances)} EC2 instances for {self.customer_name} in {region}"
                )

            return instances

    def list_s3_buckets(
        self,
        context: Optional[InitResourceContext] = None
    ) -> list[dict[str, Any]]:
        """
        List S3 buckets in the customer's AWS account.

        Note: S3 bucket listing is global (not region-specific)

        Args:
            context: Optional execution context for logging

        Returns:
            List of S3 bucket metadata
        """
        if self.demo_mode:
            log_msg = (
                f"[DEMO MODE] Would list S3 buckets for {self.customer_name}"
            )
            if self.role_arn:
                log_msg += f"\n  - Would assume role: {self.role_arn}"

            if context:
                context.log.info(log_msg)

            # Return mock data
            return [
                {"name": f"{self.customer_name}-data-bucket", "region": "us-east-1"},
                {"name": f"{self.customer_name}-logs-bucket", "region": "us-west-2"},
            ]
        else:
            session = self.get_session()
            s3_client = session.client('s3')
            response = s3_client.list_buckets()

            buckets = [
                {'name': bucket['Name'], 'creation_date': bucket['CreationDate']}
                for bucket in response['Buckets']
            ]

            if context:
                context.log.info(
                    f"Listed {len(buckets)} S3 buckets for {self.customer_name}"
                )

            return buckets

    def list_rds_instances(
        self,
        region: str,
        context: Optional[InitResourceContext] = None
    ) -> list[dict[str, Any]]:
        """
        List RDS database instances in the customer's AWS account.

        Args:
            region: AWS region to query
            context: Optional execution context for logging

        Returns:
            List of RDS instance metadata
        """
        if self.demo_mode:
            log_msg = (
                f"[DEMO MODE] Would list RDS instances for {self.customer_name} "
                f"in region {region}"
            )
            if context:
                context.log.info(log_msg)

            # Return mock data
            return [
                {
                    "db_instance_id": f"{self.customer_name}-postgres-prod",
                    "engine": "postgres",
                    "size": "db.t3.medium"
                },
            ]
        else:
            session = self.get_session()
            rds_client = session.client('rds', region_name=region)
            response = rds_client.describe_db_instances()

            instances = [
                {
                    'db_instance_id': db['DBInstanceIdentifier'],
                    'engine': db['Engine'],
                    'size': db['DBInstanceClass'],
                }
                for db in response['DBInstances']
            ]

            if context:
                context.log.info(
                    f"Listed {len(instances)} RDS instances for {self.customer_name} in {region}"
                )

            return instances
