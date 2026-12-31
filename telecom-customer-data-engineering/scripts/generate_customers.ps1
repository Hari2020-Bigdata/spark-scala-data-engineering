param(
  [int]$Rows = 1000,
  [int]$Seed = 20261231,
  [string]$OutputPath = (Join-Path $PSScriptRoot '..\data\customers.csv')
)

$ErrorActionPreference = 'Stop'
if ($Rows -ne 1000) { throw 'This project dataset is specified to contain exactly 1,000 records.' }

$culture = [System.Globalization.CultureInfo]::InvariantCulture
$outputFile = [System.IO.Path]::GetFullPath($OutputPath)
[System.IO.Directory]::CreateDirectory([System.IO.Path]::GetDirectoryName($outputFile)) | Out-Null
$random = [System.Random]::new($Seed)
$firstNames = @('Aarav', 'Asha', 'Dev', 'Diya', 'Ishaan', 'Kavya', 'Mira', 'Neel', 'Rohan', 'Sana', 'Tara', 'Vikram', 'Zara', 'Arjun', 'Anaya', 'Kabir')
$lastNames = @('Shah', 'Rao', 'Patel', 'Mehta', 'Nair', 'Iyer', 'Kapoor', 'Das', 'Singh', 'Kumar', 'Joshi', 'Menon', 'Gupta', 'Chopra', 'Reddy', 'Verma')
$cities = @('Mumbai', 'BOMBAY', 'mumbai city', 'Pune', 'Bangalore', 'BENGALURU', 'Chennai', 'MADRAS', 'Hyderabad', 'Delhi', 'Kolkata', 'Ahmedabad', 'Jaipur')
$states = @('MH', 'Maharashtra', 'KA', 'Karnataka', 'TN', 'Tamil Nadu', 'TS', 'Telangana', 'DL', 'Delhi', 'WB', 'West Bengal', 'GJ', 'Gujarat')
$plans = @('prepaid', 'POSTPAID', 'Family', 'business')
$paymentStatuses = @('PAID', 'paid', 'Pending', 'FAILED', 'Overdue', 'success')
$networkTypes = @('4G', '5G', 'LTE')
$customerStatuses = @('active', 'ACTIVE', 'suspended', 'closed')
$dateBase = [datetime]::new(2022, 1, 1)
$writer = [System.IO.StreamWriter]::new($outputFile, $false, [System.Text.UTF8Encoding]::new($false), 65536)

try {
  $writer.WriteLine('customer_id,customer_name,age,gender,city,state,plan_type,plan_amount,activation_date,last_recharge_date,data_used_gb,data_limit_gb,voice_minutes,sms_count,monthly_bill,payment_status,network_type,customer_status,complaints_count,churn')

  for ($i = 1; $i -le 1000; $i++) {
    $duplicateRow = $i -gt 970
    $customerId = if ($duplicateRow) { 710000 + ($i - 970) } else { 710000 + $i }
    if ($duplicateRow) { $customerId = 710000 + ($i - 970) }

    $name = $firstNames[$random.Next(0, $firstNames.Length)] + ' ' + $lastNames[$random.Next(0, $lastNames.Length)]
    if ($i % 101 -eq 0) { $name = '' }
    $age = $random.Next(18, 76).ToString($culture)
    if ($i % 43 -eq 0) { $age = '-4' }
    elseif ($i % 97 -eq 0) { $age = 'N/A' }

    $gender = @('male', 'FEMALE', 'Other')[$random.Next(0, 3)]
    if ($i % 37 -eq 0) { $gender = '' }
    $city = $cities[$random.Next(0, $cities.Length)]
    if ($i % 47 -eq 0) { $city = '' }
    $state = $states[$random.Next(0, $states.Length)]
    if ($i % 61 -eq 0) { $state = '' }
    $plan = $plans[$random.Next(0, $plans.Length)]
    $planAmount = @('199.00', '299.00', '499.00', '799.00', '999.00', '1499.00')[$random.Next(0, 6)]
    if ($i % 59 -eq 0) { $planAmount = '-99.00' }
    elseif ($i % 113 -eq 0) { $planAmount = 'oops' }

    $activationDate = $dateBase.AddDays($random.Next(0, 1460)).ToString('yyyy-MM-dd', $culture)
    $lastRechargeDate = $dateBase.AddDays($random.Next(100, 1800)).ToString('yyyy-MM-dd', $culture)
    if ($duplicateRow) { $lastRechargeDate = '2026-12-15' }
    if ($i % 83 -eq 0) { $activationDate = '32-13-2025' }
    if ($i % 89 -eq 0) { $lastRechargeDate = 'not-a-date' }

    $dataLimit = @('15.0', '30.0', '60.0', '100.0', '150.0')[$random.Next(0, 5)]
    $dataUsed = ([Math]::Round($random.NextDouble() * 1.35 * [double]$dataLimit, 2)).ToString('F2', $culture)
    if ($i % 67 -eq 0) { $dataUsed = '-3.5' }
    $voiceMinutes = $random.Next(0, 1600).ToString($culture)
    $smsCount = $random.Next(0, 550).ToString($culture)

    $monthlyBill = ($random.Next(10000, 250001) / 100.0).ToString('F2', $culture)
    if ($i % 53 -eq 0) { $monthlyBill = '75000.00' }
    elseif ($i % 71 -eq 0) { $monthlyBill = 'N/A' }

    $paymentStatus = $paymentStatuses[$random.Next(0, $paymentStatuses.Length)]
    if ($i % 79 -eq 0) { $paymentStatus = 'PAYMENT?'
    }
    $networkType = $networkTypes[$random.Next(0, $networkTypes.Length)]
    $customerStatus = $customerStatuses[$random.Next(0, $customerStatuses.Length)]
    $complaints = $random.Next(0, 9).ToString($culture)
    $churn = if ($random.NextDouble() -lt 0.17) { '1' } else { '0' }

    $fields = @($customerId, $name, $age, $gender, $city, $state, $plan, $planAmount, $activationDate, $lastRechargeDate, $dataUsed, $dataLimit, $voiceMinutes, $smsCount, $monthlyBill, $paymentStatus, $networkType, $customerStatus, $complaints, $churn)
    $writer.WriteLine(($fields -join ','))
  }
}
finally {
  $writer.Dispose()
}

Write-Output "Generated exactly 1,000 fictional telecom records at $outputFile"
