#!/usr/bin/env bash
# Records the machine state before a run: hardware, OS, power source and plan, Docker limits,
# CPU load and the busiest processes. Values are printed as found, without interpretation.
set -uo pipefail
export MSYS_NO_PATHCONV=1

echo "date: $(date -Iseconds)"
echo "note: k6, the services, PostgreSQL, Kafka and the observability stack run on this same machine"
if command -v powershell.exe > /dev/null 2>&1; then
  powershell.exe -NoProfile -Command '
    $cpu = Get-CimInstance Win32_Processor
    $cs = Get-CimInstance Win32_ComputerSystem
    $os = Get-CimInstance Win32_OperatingSystem
    "cpu: {0} ({1} cores, {2} threads, max {3} MHz)" -f $cpu.Name.Trim(), $cpu.NumberOfCores, $cpu.NumberOfLogicalProcessors, $cpu.MaxClockSpeed
    "ram_bytes: {0}" -f $cs.TotalPhysicalMemory
    "os: {0} {1} build {2}" -f $os.Caption, $os.Version, $os.BuildNumber
    "free_ram_bytes: {0}" -f ($os.FreePhysicalMemory * 1024)
    $battery = Get-CimInstance Win32_Battery
    if ($battery) {
      $online = (Get-CimInstance -Namespace root\wmi -ClassName BatteryStatus -ErrorAction SilentlyContinue | Select-Object -First 1).PowerOnline
      "power_online: {0}" -f $online
      "battery_status: {0} (2 means on AC power)" -f $battery.BatteryStatus
      "battery_charge_percent: {0}" -f $battery.EstimatedChargeRemaining
    } else { "power_online: no battery found" }
    "power_plan: {0}" -f ((powercfg /getactivescheme) -join " ")
    $overlay = (Get-ItemProperty "HKLM:\SYSTEM\CurrentControlSet\Control\Power\User\PowerSchemes" -ErrorAction SilentlyContinue).ActiveOverlayAcPowerScheme
    $modes = @{ "ded574b5-45a0-4f42-8737-46345c09c238" = "best performance"; "961cc777-2547-4f9d-8174-7d86181b8a7a" = "best power efficiency"; "00000000-0000-0000-0000-000000000000" = "balanced" }
    "power_mode_on_ac: {0} ({1})" -f $overlay, $modes[[string]$overlay]
    $load = 1..5 | ForEach-Object { (Get-CimInstance Win32_PerfFormattedData_PerfOS_Processor | Where-Object { $_.Name -eq "_Total" }).PercentProcessorTime; Start-Sleep -Seconds 1 }
    "cpu_percent_5s_before_run: {0}" -f ($load -join ",")
    "disks:"
    Get-PhysicalDisk | ForEach-Object { "  disk {0}: {1}, {2}, {3}, {4:F0} GB" -f $_.DeviceId, $_.FriendlyName, $_.MediaType, $_.BusType, ($_.Size / 1GB) }
    Get-Partition | Where-Object DriveLetter | ForEach-Object { "  drive {0}: on disk {1}" -f $_.DriveLetter, $_.DiskNumber }
    Get-ChildItem "HKCU:\Software\Microsoft\Windows\CurrentVersion\Lxss" -ErrorAction SilentlyContinue | ForEach-Object { $d = Get-ItemProperty $_.PSPath; "  wsl distribution {0}: {1}" -f $d.DistributionName, $d.BasePath }
    "process_count: {0}" -f (Get-Process).Count
    "top_processes_by_cpu_seconds:"
    Get-Process | Sort-Object CPU -Descending | Select-Object -First 12 | ForEach-Object { "  {0} cpu_s={1:F0} ws_mb={2:F0}" -f $_.ProcessName, $_.CPU, ($_.WorkingSet64 / 1MB) }
  ' 2>&1 | tr -d '\r'
else
  echo "cpu: $(grep -m1 'model name' /proc/cpuinfo | cut -d: -f2- | xargs) ($(nproc) threads)"
  echo "ram_bytes: $(awk '/MemTotal/ {print $2 * 1024}' /proc/meminfo)"
  echo "os: $(uname -srmo)"
  echo "loadavg: $(cat /proc/loadavg)"
fi
echo "docker: $(docker info --format 'server {{.ServerVersion}}, {{.NCPU}} cpus, {{.MemTotal}} bytes memory, os {{.OperatingSystem}}' 2>&1)"
