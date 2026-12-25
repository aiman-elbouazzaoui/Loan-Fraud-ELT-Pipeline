import pandas as pd

seed = 42

#only 13 columns are used from the total

COLUMNS = [
    'fraud_bool',
    'income',
    'customer_age',
    'payment_type',
    'credit_risk_score',
    'housing_status',
    'name_email_similarity',
    'proposed_credit_limit',
    'device_distinct_emails_8w', 
    'prev_address_months_count', 
    'bank_months_count',
    'source', 
    'month'
]

df = pd.read_csv('Data/Base.csv', usecols=COLUMNS)

#random smaple: keeps the natural fruad rate (about 1.1% ) and shuffles the order
sample = df.sample(n=100_000,random_state=seed)


#keep the original row number so every event can be traced back to the source file
sample = sample.reset_index().rename(columns={'index':'source_row'})


sample.to_csv('Data/loan_sample.csv',index=False)

print(len(sample), 'rows, fraud rate', round(sample['fraud_bool'].mean(), 4))

