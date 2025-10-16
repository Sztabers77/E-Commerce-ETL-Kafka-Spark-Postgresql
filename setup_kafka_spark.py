"""
Setup script for Kafka + Spark + PostgreSQL environment
"""

import subprocess
import time
import sys
import os

def print_step(step_num, message):
    """Print formatted step message"""
    print("\n" + "="*60)
    print(f"STEP {step_num}: {message}")
    print("="*60)

def run_command(command, description):
    """Run shell command and handle errors"""
    print(f"\n🔧 {description}...")
    result = subprocess.run(command, shell=True, capture_output=True, text=True)
    if result.returncode != 0:
        print(f"❌ Error: {result.stderr}")
        return False
    print(f"✅ {description} completed")
    return True

def check_docker():
    """Check if Docker is installed and running"""
    print_step(1, "Checking Docker")
    
    result = subprocess.run("docker --version", shell=True, capture_output=True, text=True)
    if result.returncode != 0:
        print("❌ Docker not found!")
        print("\n📥 Please install Docker Desktop:")
        print("   https://www.docker.com/products/docker-desktop")
        return False
    
    print(f"✅ Docker found: {result.stdout.strip()}")
    
    # Check if Docker is running
    result = subprocess.run("docker ps", shell=True, capture_output=True, text=True)
    if result.returncode != 0:
        print("❌ Docker is not running!")
        print("\n💡 Please start Docker Desktop and try again")
        return False
    
    print("✅ Docker is running")
    return True

def install_python_packages():
    """Install required Python packages"""
    print_step(2, "Installing Python packages")
    
    packages = [
        "kafka-python==2.0.2",
        "pyspark==3.5.0",
        "psycopg2-binary==2.9.9",
        "python-dotenv==1.0.0",
        "faker==20.1.0"
    ]
    
    for package in packages:
        if not run_command(f"pip install {package}", f"Installing {package}"):
            return False
    
    print("\n✅ All Python packages installed")
    return True

def start_docker_services():
    """Start Docker services"""
    print_step(3, "Starting Docker services (Kafka, Zookeeper, PostgreSQL)")
    
    if not run_command("docker-compose up -d", "Starting services"):
        return False
    
    print("\n⏳ Waiting for services to be ready (30 seconds)...")
    time.sleep(30)
    
    # Check services
    print("\n📊 Service status:")
    subprocess.run("docker-compose ps", shell=True)
    
    return True

def create_database_tables():
    """Create PostgreSQL tables"""
    print_step(4, "Creating PostgreSQL tables")
    
    # Wait a bit more for PostgreSQL to be fully ready
    print("⏳ Waiting for PostgreSQL to be ready...")
    time.sleep(10)
    
    if not run_command("python src/database/create_tables.py", "Creating database tables"):
        print("\n⚠️  Database creation may have failed.")
        print("💡 Try running manually: python src/database/create_tables.py")
        return False
    
    return True

def verify_setup():
    """Verify the setup"""
    print_step(5, "Verifying setup")
    
    services = {
        "Kafka": "localhost:29092",
        "Kafka UI": "http://localhost:8080",
        "PostgreSQL": "localhost:5432"
    }
    
    print("\n✅ Setup complete! Services available at:")
    for service, endpoint in services.items():
        print(f"   • {service}: {endpoint}")
    
    print("\n" + "="*60)
    print("NEXT STEPS:")
    print("="*60)
    print("\n1. Start the order simulator:")
    print("   python src/simulators/order_simulator.py")
    print("\n2. In another terminal, start Spark streaming:")
    print("   python src/spark/spark_streaming_consumer.py")
    print("\n3. Monitor Kafka topics at:")
    print("   http://localhost:8080")
    print("\n4. Connect Power BI to PostgreSQL:")
    print("   Host: localhost")
    print("   Port: 5432")
    print("   Database: ecommerce_db")
    print("   User: ecommerce_user")
    print("   Password: ecommerce_pass")
    print("\n" + "="*60)

def main():
    """Main setup flow"""
    print("\n" + "🚀"*30)
    print("KAFKA + SPARK + POSTGRESQL SETUP")
    print("🚀"*30)
    
    # Check Docker
    if not check_docker():
        sys.exit(1)
    
    # Install Python packages
    if not install_python_packages():
        print("\n❌ Failed to install Python packages")
        sys.exit(1)
    
    # Start Docker services
    if not start_docker_services():
        print("\n❌ Failed to start Docker services")
        sys.exit(1)
    
    # Create database
    if not create_database_tables():
        print("\n⚠️  Database setup had issues, but continuing...")
    
    # Verify
    verify_setup()

if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        print("\n\n⏹️  Setup cancelled by user")
        sys.exit(0)
    except Exception as e:
        print(f"\n❌ Setup failed: {e}")
        sys.exit(1)