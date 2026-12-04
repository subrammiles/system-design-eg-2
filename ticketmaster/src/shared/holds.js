// Seat holds in Redis. One hash per event:  seats:{event}  field = seat id, value =
//     ''                       available
//     'H|{holdId}|{expiresMs}' held until expiresMs (expiry is checked lazily: no cleanup job needed)
//     'S'                      sold
// Every operation is ONE Lua script, so it runs atomically: two users can never both get a seat,
// and a hold on 4 seats gets all 4 or none. All times come from Redis's own clock (TIME).
const PRELUDE = `
  local t = redis.call('TIME')
  local now = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
  local function expiry(v) return tonumber(string.match(v, '|(%d+)$')) end
  local function isFree(v)
    if v == false or v == '' then return true end
    if string.sub(v, 1, 2) == 'H|' then return expiry(v) <= now end
    return false
  end
`;

export const scripts = {
  // KEYS: seats hash, seat order list, user's active hold, hold record
  // ARGV: holdId, ttlMs, user, event, then either seat ids or '#best', quantity
  holdSeats: {
    numberOfKeys: 4,
    lua: `${PRELUDE}
      local current = redis.call('GET', KEYS[3])
      if current then return {'ERR', 'ALREADY_HOLDING', current} end
      local seats = {}
      if ARGV[5] == '#best' then
        -- Best available, decided INSIDE Redis: scan seats best-first and take the first run of
        -- N adjacent free seats in one row. No read-then-write race, no retries.
        local qty = tonumber(ARGV[6])
        local order = redis.call('LRANGE', KEYS[2], 0, -1)
        local run, runRow, free = {}, nil, 0
        for i = 1, #order, 500 do
          local chunk = {}
          for j = i, math.min(i + 499, #order) do chunk[#chunk + 1] = order[j] end
          local vals = redis.call('HMGET', KEYS[1], unpack(chunk))
          for j, s in ipairs(chunk) do
            local row = string.match(s, '^(.-)%-')
            if isFree(vals[j]) then
              free = free + 1
              if row ~= runRow then run, runRow = {}, row end
              run[#run + 1] = s
              if #run == qty then seats = run break end
            else
              run, runRow = {}, nil
            end
          end
          if #seats > 0 then break end
        end
        if #seats == 0 then return {'ERR', free == 0 and 'SOLD_OUT' or 'NO_ADJACENT_SEATS'} end
      else
        for i = 5, #ARGV do seats[#seats + 1] = ARGV[i] end
        local vals = redis.call('HMGET', KEYS[1], unpack(seats))
        for i, v in ipairs(vals) do
          if v == false then return {'ERR', 'UNKNOWN_SEAT', seats[i]} end
          if not isFree(v) then return {'ERR', 'SEAT_TAKEN', seats[i]} end
        end
      end
      local exp = now + tonumber(ARGV[2])
      local value = 'H|' .. ARGV[1] .. '|' .. exp
      for _, s in ipairs(seats) do redis.call('HSET', KEYS[1], s, value) end
      redis.call('SET', KEYS[3], ARGV[1], 'PX', ARGV[2])
      redis.call('HSET', KEYS[4], 'event', ARGV[4], 'user', ARGV[3], 'seats', table.concat(seats, ','), 'expiresAt', exp)
      redis.call('PEXPIRE', KEYS[4], ARGV[2])
      return {'OK', table.concat(seats, ','), tostring(exp)}`,
  },

  // Payment is starting: check the hold still owns every seat and extend it to the payment
  // window, so the seats can't expire while the card is being charged.
  // KEYS: seats hash, user's active hold, hold record     ARGV: holdId, extendMs, seat ids...
  extendHold: {
    numberOfKeys: 3,
    lua: `${PRELUDE}
      local prefix = 'H|' .. ARGV[1] .. '|'
      for i = 3, #ARGV do
        local v = redis.call('HGET', KEYS[1], ARGV[i])
        if not v or string.sub(v, 1, #prefix) ~= prefix or expiry(v) <= now then return 'EXPIRED' end
      end
      local exp = now + tonumber(ARGV[2])
      for i = 3, #ARGV do redis.call('HSET', KEYS[1], ARGV[i], prefix .. exp) end
      redis.call('PEXPIRE', KEYS[2], ARGV[2])
      redis.call('PEXPIRE', KEYS[3], ARGV[2])
      redis.call('HSET', KEYS[3], 'expiresAt', exp)
      return 'OK'`,
  },

  // After the database committed the sale. KEYS: seats hash, user's hold, hold record, user's bought counter
  markSold: {
    numberOfKeys: 4,
    lua: `
      for i = 2, #ARGV do redis.call('HSET', KEYS[1], ARGV[i], 'S') end
      redis.call('DEL', KEYS[2], KEYS[3])
      redis.call('INCRBY', KEYS[4], #ARGV - 1)
      return 'OK'`,
  },

  // Give seats back (user cancelled, or the sale failed). Only seats still held by THIS hold.
  // KEYS: seats hash, user's hold, hold record     ARGV: holdId, seat ids...
  release: {
    numberOfKeys: 3,
    lua: `
      local prefix = 'H|' .. ARGV[1] .. '|'
      local n = 0
      for i = 2, #ARGV do
        local v = redis.call('HGET', KEYS[1], ARGV[i])
        if v and string.sub(v, 1, #prefix) == prefix then redis.call('HSET', KEYS[1], ARGV[i], '') n = n + 1 end
      end
      if redis.call('GET', KEYS[2]) == ARGV[1] then redis.call('DEL', KEYS[2]) end
      redis.call('DEL', KEYS[3])
      return n`,
  },

  // Rebuild an event's seat state from Postgres, only if it is missing (Redis restarted or evicted).
  // Atomic check-and-load: two API instances doing it at once can't overwrite a fresh hold.
  // KEYS: seats hash, seat order list    ARGV: seat, state, seat, state, ...
  loadSeats: {
    numberOfKeys: 2,
    lua: `
      if redis.call('EXISTS', KEYS[1]) == 1 then return 0 end
      for i = 1, #ARGV, 1000 do
        local chunk = {}
        for j = i, math.min(i + 999, #ARGV) do chunk[#chunk + 1] = ARGV[j] end
        redis.call('HSET', KEYS[1], unpack(chunk))
      end
      redis.call('DEL', KEYS[2])
      for i = 1, #ARGV, 2000 do
        local ids = {}
        for j = i, math.min(i + 1999, #ARGV), 2 do ids[#ids + 1] = ARGV[j] end
        redis.call('RPUSH', KEYS[2], unpack(ids))
      end
      return 1`,
  },
};

export const keys = {
  seats: (e) => `seats:{${e}}`,
  order: (e) => `seatorder:{${e}}`,
  userHold: (e, u) => `userhold:{${e}}:${u}`,
  hold: (e, h) => `hold:{${e}}:${h}`,
  bought: (e, u) => `bought:{${e}}:${u}`,
};
// The {event} hash tag puts all of an event's keys in one Redis Cluster slot, so the scripts
// still work when Redis is sharded: events are spread across shards, each event lives on one.

export function defineScripts(redis) {
  for (const [name, def] of Object.entries(scripts)) redis.defineCommand(name, def);
  return redis;
}
