# Daily Power BI Dashboard Refresh Tutorial

## Architecture Overview

This tutorial covers setting up an automated daily refresh pipeline for Power BI dashboards using:
- **Apache Airflow** (hosted on Azure VM) for ETL orchestration
- **Azure Blob Storage** for data storage
- **Power BI Service** for dashboard refresh

## Prerequisites

- Azure subscription with appropriate permissions
- Power BI Pro or Premium license
- Basic knowledge of Python and SQL
- Understanding of ETL concepts

## Part 1: Azure VM Setup for Airflow

### 1.1 Create and Configure Azure VM

```bash
# Create resource group
az group create --name rg-airflow --location eastus

# Create VM
az vm create \
  --resource-group rg-airflow \
  --name vm-airflow \
  --image UbuntuLTS \
  --admin-username azureuser \
  --generate-ssh-keys \
  --size Standard_D2s_v3
```

### 1.2 Install Airflow Dependencies

```bash
# SSH into VM
ssh azureuser@<vm-public-ip>

# Update system
sudo apt update && sudo apt upgrade -y

# Install Python and pip
sudo apt install python3 python3-pip python3-venv -y

# Create virtual environment
python3 -m venv airflow_env
source airflow_env/bin/activate

# Install Airflow
pip install apache-airflow
pip install azure-storage-blob
pip install pandas
pip install sqlalchemy
```

### 1.3 Initialize Airflow

```bash
# Set Airflow home
export AIRFLOW_HOME=~/airflow

# Initialize database
airflow db init

# Create admin user
airflow users create \
  --username admin \
  --firstname Admin \
  --lastname User \
  --role Admin \
  --email admin@example.com
```

## Part 2: Azure Blob Storage Setup

### 2.1 Create Storage Account

```bash
# Create storage account
az storage account create \
  --name datastorageaccount \
  --resource-group rg-airflow \
  --location eastus \
  --sku Standard_LRS

# Create container
az storage container create \
  --name powerbi-data \
  --account-name datastorageaccount
```

### 2.2 Get Connection Strings

```bash
# Get connection string
az storage account show-connection-string \
  --name datastorageaccount \
  --resource-group rg-airflow
```

## Part 3: Create Airflow DAG for ETL

### 3.1 Sample ETL DAG

Create file: `~/airflow/dags/daily_powerbi_refresh.py`

```python
from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python_operator import PythonOperator
from airflow.operators.bash_operator import BashOperator
from azure.storage.blob import BlobServiceClient
import pandas as pd
import logging

# Default arguments
default_args = {
    'owner': 'data-team',
    'depends_on_past': False,
    'start_date': datetime(2024, 1, 1),
    'email_on_failure': True,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

# Define DAG
dag = DAG(
    'daily_powerbi_refresh',
    default_args=default_args,
    description='Daily ETL for Power BI Dashboard',
    schedule_interval='0 6 * * *',  # Run daily at 6 AM
    catchup=False,
    tags=['powerbi', 'etl']
)

def extract_data(**context):
    """Extract data from source systems"""
    logging.info("Starting data extraction...")
    
    # Example: Extract from database/API
    # Replace with your actual data source
    sample_data = {
        'date': pd.date_range(start='2024-01-01', periods=100),
        'sales': np.random.randint(1000, 5000, 100),
        'region': np.random.choice(['North', 'South', 'East', 'West'], 100)
    }
    
    df = pd.DataFrame(sample_data)
    
    # Save to temporary location
    df.to_csv('/tmp/extracted_data.csv', index=False)
    logging.info(f"Extracted {len(df)} rows")
    
    return '/tmp/extracted_data.csv'

def transform_data(**context):
    """Transform and clean data"""
    logging.info("Starting data transformation...")
    
    # Read extracted data
    df = pd.read_csv('/tmp/extracted_data.csv')
    
    # Example transformations
    df['date'] = pd.to_datetime(df['date'])
    df['sales_category'] = df['sales'].apply(
        lambda x: 'High' if x > 3000 else 'Medium' if x > 2000 else 'Low'
    )
    
    # Aggregate data
    daily_summary = df.groupby(['date', 'region']).agg({
        'sales': 'sum',
        'sales_category': 'first'
    }).reset_index()
    
    # Save transformed data
    daily_summary.to_csv('/tmp/transformed_data.csv', index=False)
    logging.info(f"Transformed data saved with {len(daily_summary)} rows")
    
    return '/tmp/transformed_data.csv'

def load_to_blob(**context):
    """Load data to Azure Blob Storage"""
    logging.info("Loading data to Azure Blob Storage...")
    
    # Connection string (store in Airflow Variables for security)
    connection_string = "your_connection_string_here"
    blob_service_client = BlobServiceClient.from_connection_string(connection_string)
    
    # Upload file
    blob_name = f"daily_data/{datetime.now().strftime('%Y-%m-%d')}/powerbi_data.csv"
    
    with open('/tmp/transformed_data.csv', 'rb') as data:
        blob_service_client.upload_blob(
            name=blob_name,
            data=data,
            container='powerbi-data',
            overwrite=True
        )
    
    logging.info(f"Data uploaded to blob: {blob_name}")
    return blob_name

def trigger_powerbi_refresh(**context):
    """Trigger Power BI dataset refresh"""
    import requests
    
    # Power BI REST API configuration
    # These should be stored as Airflow Variables
    tenant_id = "your_tenant_id"
    client_id = "your_client_id"
    client_secret = "your_client_secret"
    workspace_id = "your_workspace_id"
    dataset_id = "your_dataset_id"
    
    # Get access token
    token_url = f"https://login.microsoftonline.com/{tenant_id}/oauth2/v2.0/token"
    token_data = {
        'grant_type': 'client_credentials',
        'client_id': client_id,
        'client_secret': client_secret,
        'scope': 'https://analysis.windows.net/powerbi/api/.default'
    }
    
    token_response = requests.post(token_url, data=token_data)
    access_token = token_response.json()['access_token']
    
    # Trigger refresh
    refresh_url = f"https://api.powerbi.com/v1.0/myorg/groups/{workspace_id}/datasets/{dataset_id}/refreshes"
    headers = {
        'Authorization': f'Bearer {access_token}',
        'Content-Type': 'application/json'
    }
    
    refresh_response = requests.post(refresh_url, headers=headers)
    
    if refresh_response.status_code == 202:
        logging.info("Power BI refresh triggered successfully")
    else:
        logging.error(f"Failed to trigger refresh: {refresh_response.text}")
        raise Exception("Power BI refresh failed")

# Define tasks
extract_task = PythonOperator(
    task_id='extract_data',
    python_callable=extract_data,
    dag=dag
)

transform_task = PythonOperator(
    task_id='transform_data',
    python_callable=transform_data,
    dag=dag
)

load_task = PythonOperator(
    task_id='load_to_blob',
    python_callable=load_to_blob,
    dag=dag
)

refresh_task = PythonOperator(
    task_id='trigger_powerbi_refresh',
    python_callable=trigger_powerbi_refresh,
    dag=dag
)

# Set task dependencies
extract_task >> transform_task >> load_task >> refresh_task
```

## Part 4: Power BI Service Configuration

### 4.1 Create Azure Service Principal

```bash
# Create service principal
az ad sp create-for-rbac --name "powerbi-refresh-sp" \
  --role contributor \
  --scopes /subscriptions/{subscription-id}/resourceGroups/rg-airflow
```

### 4.2 Power BI Service Setup

1. **Enable Service Principal in Power BI Admin Portal**
   - Go to Power BI Admin Portal
   - Navigate to Developer settings
   - Enable "Service principals can use Power BI APIs"

2. **Add Service Principal to Workspace**
   - Open your Power BI workspace
   - Go to Access settings
   - Add service principal as Member or Admin

3. **Configure Dataset Connection**
   - Create Power BI dataset connected to Azure Blob Storage
   - Use "Azure Blob Storage" connector
   - Configure connection to your storage account
   - Set up incremental refresh if needed

### 4.3 Dataset Refresh Settings

In Power BI Service:
1. Go to your dataset settings
2. Configure "Scheduled refresh"
3. Set data source credentials
4. Enable refresh (optional - since Airflow will trigger it)

## Part 5: Security and Configuration

### 5.1 Store Secrets in Airflow Variables

```bash
# Set Airflow variables
airflow variables set azure_storage_connection_string "your_connection_string"
airflow variables set powerbi_tenant_id "your_tenant_id"
airflow variables set powerbi_client_id "your_client_id"
airflow variables set powerbi_client_secret "your_client_secret"
airflow variables set powerbi_workspace_id "your_workspace_id"
airflow variables set powerbi_dataset_id "your_dataset_id"
```

### 5.2 Update DAG to Use Variables

```python
from airflow.models import Variable

# In your DAG functions, replace hardcoded values with:
connection_string = Variable.get("azure_storage_connection_string")
tenant_id = Variable.get("powerbi_tenant_id")
client_id = Variable.get("powerbi_client_id")
client_secret = Variable.get("powerbi_client_secret")
workspace_id = Variable.get("powerbi_workspace_id")
dataset_id = Variable.get("powerbi_dataset_id")
```

## Part 6: Start Airflow Services

### 6.1 Start Airflow

```bash
# Start scheduler (in one terminal)
source airflow_env/bin/activate
export AIRFLOW_HOME=~/airflow
airflow scheduler

# Start webserver (in another terminal)
source airflow_env/bin/activate
export AIRFLOW_HOME=~/airflow
airflow webserver --port 8080
```

### 6.2 Access Airflow UI

Open browser: `http://<vm-public-ip>:8080`

## Part 7: Monitoring and Troubleshooting

### 7.1 Monitor DAG Execution

- Check Airflow UI for DAG runs
- Review task logs for errors
- Set up email alerts for failures

### 7.2 Power BI Refresh Monitoring

```python
def check_refresh_status(**context):
    """Check Power BI refresh status"""
    # Use Power BI REST API to check refresh status
    # Implementation similar to trigger_powerbi_refresh
    pass
```

### 7.3 Common Issues and Solutions

1. **Authentication Errors**
   - Verify service principal permissions
   - Check token expiration

2. **Data Connection Issues**
   - Validate Azure Blob Storage connection
   - Check firewall settings

3. **Airflow Task Failures**
   - Review task logs in Airflow UI
   - Check Python dependencies

## Part 8: Best Practices

### 8.1 Data Quality Checks

Add data validation tasks:

```python
def validate_data(**context):
    """Validate data quality before loading"""
    df = pd.read_csv('/tmp/transformed_data.csv')
    
    # Check for nulls
    if df.isnull().sum().sum() > 0:
        raise ValueError("Data contains null values")
    
    # Check row count
    if len(df) == 0:
        raise ValueError("No data to process")
    
    logging.info("Data validation passed")
```

### 8.2 Error Handling and Notifications

```python
from airflow.operators.email_operator import EmailOperator

failure_email = EmailOperator(
    task_id='send_failure_email',
    to=['admin@company.com'],
    subject='Daily ETL Failed',
    html_content='The daily Power BI refresh pipeline failed.',
    dag=dag,
    trigger_rule='one_failed'
)
```

### 8.3 Performance Optimization

- Use incremental data loading
- Implement data partitioning
- Optimize SQL queries
- Use Power BI incremental refresh

## Conclusion

This tutorial provides a complete pipeline for daily Power BI dashboard refresh using Airflow on Azure VM. The solution is scalable, maintainable, and follows best practices for data pipeline orchestration.

Remember to:
- Test thoroughly in development environment
- Monitor performance and costs
- Implement proper error handling
- Keep credentials secure
- Document your customizations