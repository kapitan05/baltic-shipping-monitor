# Idempotent HBase table creation script for Baltic Weather & Shipping Monitor.
# Run via: hbase shell -n infra/hbase_init.hb

unless exists('vessel_state')
  create 'vessel_state', {NAME => 's', VERSIONS => 1}, {NAME => 'w', VERSIONS => 1}
end

unless exists('vessel_track')
  create 'vessel_track', {NAME => 'p', VERSIONS => 1, TTL => 604800}
end

unless exists('weather_now')
  create 'weather_now', {NAME => 'w', VERSIONS => 1}
end

unless exists('port_delay_daily')
  create 'port_delay_daily', {NAME => 'd', VERSIONS => 1}
end

unless exists('events')
  create 'events', {NAME => 'e', VERSIONS => 1}
end

list
exit
