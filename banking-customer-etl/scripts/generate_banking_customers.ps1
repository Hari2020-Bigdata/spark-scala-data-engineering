param(
  [int]$Rows = 100000,
  [int]$Seed = 20261231,
  [string]$OutputPath = (Join-Path $PSScriptRoot '..\data\banking_customers.csv')
)

$ErrorActionPreference = 'Stop'
$invariantCulture = [System.Globalization.CultureInfo]::InvariantCulture
$outputFullPath = [System.IO.Path]::GetFullPath($OutputPath)
$outputDirectory = [System.IO.Path]::GetDirectoryName($outputFullPath)
[System.IO.Directory]::CreateDirectory($outputDirectory) | Out-Null

$firstNames = @('Aarav', 'Asha', 'Dev', 'Diya', 'Ishaan', 'Kavya', 'Mira', 'Neel', 'Rohan', 'Sana', 'Tara', 'Vikram', 'Zara', 'Arjun', 'Anaya', 'Kabir')
$lastNames = @('Shah', 'Rao', 'Patel', 'Mehta', 'Nair', 'Iyer', 'Kapoor', 'Das', 'Singh', 'Kumar', 'Joshi', 'Menon', 'Gupta', 'Chopra', 'Reddy', 'Verma')
$cities = @('Mumbai', 'Pune', 'Bengaluru', 'Chennai', 'Hyderabad', 'Delhi', 'Kolkata', 'Ahmedabad', 'Jaipur', 'Kochi', 'Indore', 'Lucknow')
$states = @('MH', 'MH', 'KA', 'TN', 'TS', 'DL', 'WB', 'GJ', 'RJ', 'KL', 'MP', 'UP')
$accountTypes = @('savings', 'checking', 'salary', 'business', 'fixed_deposit')
$random = [System.Random]::new($Seed)
$startDate = [datetime]::new(2000, 1, 1)
$utf8NoBom = [System.Text.UTF8Encoding]::new($false)
$writer = [System.IO.StreamWriter]::new($outputFullPath, $false, $utf8NoBom, 1048576)

try {
  $writer.WriteLine('customer_id,customer_name,email,age,city,state,account_type,account_balance,monthly_income,credit_score,loan_balance,credit_limit,credit_card_balance,late_payments_12m,account_open_date,is_active')

  for ($i = 1; $i -le $Rows; $i++) {
    $customerId = 100000 + $i
    $customerName = $firstNames[$random.Next(0, $firstNames.Length)] + ' ' + $lastNames[$random.Next(0, $lastNames.Length)]
    $email = 'customer' + $customerId + '@example.invalid'
    $age = $random.Next(18, 91)
    $cityIndex = $random.Next(0, $cities.Length)
    $city = if ($i % 211 -eq 0) { '' } else { $cities[$cityIndex] }
    $state = $states[$cityIndex]
    $accountType = $accountTypes[$random.Next(0, $accountTypes.Length)]

    $balanceCents = $random.Next(-250000, 25000001)
    $accountBalance = ($balanceCents / 100.0).ToString('F2', $invariantCulture)

    $incomeCents = $random.Next(180000, 3500001)
    $monthlyIncome = if ($i % 137 -eq 0) { '' } else { ($incomeCents / 100.0).ToString('F2', $invariantCulture) }
    $creditScore = if ($i % 181 -eq 0) { '' } else { $random.Next(300, 851).ToString($invariantCulture) }

    $loanCents = $random.Next(0, 50000001)
    $loanBalance = ($loanCents / 100.0).ToString('F2', $invariantCulture)
    $creditLimitCents = $random.Next(50000, 2500001)
    $creditLimit = ($creditLimitCents / 100.0).ToString('F2', $invariantCulture)
    $cardBalanceCents = $random.Next(0, $creditLimitCents + 250001)
    $cardBalance = ($cardBalanceCents / 100.0).ToString('F2', $invariantCulture)
    $latePayments = $random.Next(0, 13)
    $openDate = $startDate.AddDays($random.Next(0, 9497)).ToString('yyyy-MM-dd', $invariantCulture)
    $isActive = if ($random.NextDouble() -lt 0.91) { 'true' } else { 'false' }

    $writer.WriteLine("$customerId,$customerName,$email,$age,$city,$state,$accountType,$accountBalance,$monthlyIncome,$creditScore,$loanBalance,$creditLimit,$cardBalance,$latePayments,$openDate,$isActive")
  }
}
finally {
  $writer.Dispose()
}

Write-Output "Generated $Rows synthetic customer records at $outputFullPath"
