import csv
import uuid
import random
from faker import Faker

# Initialize Faker
fake = Faker()

# Define subscription tiers
subscription_tiers = ['free', 'pro', 'enterprise']

# Number of rows to generate
num_rows = 10000

# Generate CSV file
with open('large_dataset.csv', 'w', newline='', encoding='utf-8') as csvfile:
    fieldnames = ['id', 'full_name', 'email', 'active_status', 'subscription_tier']
    writer = csv.DictWriter(csvfile, fieldnames=fieldnames)
    
    # Write header
    writer.writeheader()
    
    # Generate rows
    for _ in range(num_rows):
        writer.writerow({
            'id': str(uuid.uuid4()),
            'full_name': fake.name(),
            'email': fake.email(),
            'active_status': str(random.choice([True, False])),
            'subscription_tier': random.choice(subscription_tiers)
        })

print("Data generation complete")

