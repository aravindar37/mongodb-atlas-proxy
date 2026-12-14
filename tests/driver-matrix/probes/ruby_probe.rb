# The driver-matrix battery for the Ruby driver (gem mongo, 2.14 and later). Same checks as py_probe.py; see there for the output
# format. Run by run.py with GEM_HOME set to the directory of the version. Environment: DM_DB, DM_CERTS, DM_APP, DM_HOST, DM_CONTROL.
require 'json'
require 'stringio'
require 'securerandom'
require 'mongo'
Mongo::Logger.logger.level = Logger::FATAL

HOST = ENV['DM_HOST'] || '127.0.0.1'
DB = ENV['DM_DB']
CERTS = ENV['DM_CERTS']
APP = ENV['DM_APP'] || 'dm-ruby'
CONTROL = !(ENV['DM_CONTROL'].nil? || ENV['DM_CONTROL'].empty?)
TO = 'serverSelectionTimeoutMS=4000&connectTimeoutMS=4000&retryWrites=true'
PROXY_ONLY = /\A(refused\.|auth\.|tls\.|connect\.hello_is_mongos|secondary_reads\.|uri\.two_hosts)/

class Skip < StandardError; end

def uri(kind, extra = '')
  case kind
  when 'plain' then CONTROL ? "mongodb://#{HOST}:27020/#{DB}?directConnection=true&#{TO}&appName=#{APP}#{extra}" : "mongodb://#{HOST}:27016/#{DB}?#{TO}&appName=#{APP}#{extra}"
  when 'auth' then "mongodb://app-0007:pw-app-0007@#{HOST}:27017/#{DB}?authSource=admin&#{TO}&appName=#{APP}#{extra}"
  when 'tls' then "mongodb://#{HOST}:27018/#{DB}?tls=true&tlsCAFile=#{CERTS}/ca.pem&#{TO}&appName=#{APP}#{extra}"
  else "mongodb://#{HOST}:27019/#{DB}?tls=true&tlsCAFile=#{CERTS}/ca.pem&tlsCertificateKeyFile=#{CERTS}/client.pem&#{TO}&appName=#{APP}#{extra}"
  end
end

def emit(check, status, ms, detail = '')
  puts JSON.generate('check' => check, 'status' => status, 'ms' => ms, 'detail' => detail.to_s[0, 300])
  $stdout.flush
end

def run(check, refused = false)
  return if CONTROL && check =~ PROXY_ONLY
  t = Time.now
  begin
    d = yield
    emit(check, refused ? 'fail' : 'pass', ((Time.now - t) * 1000).to_i, refused ? 'was expected to be refused, but worked' : (d.is_a?(String) ? d : ''))
  rescue Skip => e
    emit(check, 'skip', 0, e.message)
  rescue Exception => e # rubocop:disable Lint/RescueException
    emit(check, refused ? 'refused' : 'fail', ((Time.now - t) * 1000).to_i, "#{e.class}: #{e.message}")
  end
end

def must(cond, msg)
  raise "assertion: #{msg}" unless cond
end

$opened = []
def client(kind = 'plain', extra = '', opts = {})
  c = Mongo::Client.new(uri(kind, extra), opts)
  $opened << c
  c
end

c = client
db = c.database
admin = c.use('admin').database
server = '?'
begin
  admin.command(ping: 1)
  server = admin.command(buildInfo: 1).first['version']
rescue Exception => e # rubocop:disable Lint/RescueException
  emit('connect.ping', 'fail', 0, "#{e.class}: #{e.message}")
  puts JSON.generate('driver' => "ruby mongo #{Mongo::VERSION}", 'server' => 'unreachable')
  exit 0
end

run('connect.ping') { admin.command(ping: 1) && '' }
run('connect.hello_is_mongos') do
  h = admin.command(hello: 1).first
  must(h['msg'] == 'isdbgrid', "hello.msg=#{h['msg']}")
  must(h['maxWireVersion'] >= 6, 'maxWireVersion')
  must(!h.key?('setName'), 'the proxy must not look like a replica set member')
  "maxWireVersion=#{h['maxWireVersion']}"
end
run('connect.buildinfo') { must(admin.command(buildInfo: 1).first['version'] == server, 'version') }

# ------------------------------------------------------------ CRUD
col = db['crud']
col.drop
run('crud.insert') do
  col.insert_one(_id: 1, k: 'a', n: 1)
  col.insert_many((2...2002).map { |i| { _id: i, k: 'b', n: i } })
end
run('crud.find_count_distinct') do
  must(col.find(_id: 5).first['n'] == 5, 'find')
  r = col.find({ k: 'b' }).projection(n: 1, _id: 0).sort(n: -1).skip(3).limit(5).to_a
  must(r.map { |d| d['n'] } == [1998, 1997, 1996, 1995, 1994], r)
  must(col.count_documents(k: 'b') == 2000, 'count_documents')
  must(col.estimated_document_count == 2001, 'estimated_document_count')
  must(col.distinct('k').sort == %w[a b], 'distinct')
end
run('crud.update_replace_delete') do
  must(col.update_one({ _id: 1 }, '$set' => { z: 1 }).modified_count == 1, 'update_one')
  must(col.update_many({ k: 'b', n: { '$lte' => 100 } }, '$inc' => { n: 1000 }).modified_count == 99, 'update_many')
  must(col.replace_one({ _id: 2 }, { _id: 2, k: 'r' }).modified_count == 1, 'replace_one')
  must(col.update_one({ _id: 5000 }, { '$set' => { k: 'u' } }, upsert: true).upserted_id == 5000, 'upsert')
  must(col.find_one_and_update({ _id: 3 }, { '$set' => { f: 1 } }, return_document: :after)['f'] == 1, 'find_one_and_update')
  must(col.find_one_and_replace({ _id: 4 }, { k: 'fr' })['k'] == 'b', 'find_one_and_replace')
  must(col.find_one_and_delete(_id: 6)['_id'] == 6, 'find_one_and_delete')
  must(col.delete_one(_id: 7).deleted_count == 1, 'delete_one')
  must(col.delete_many(k: 'u').deleted_count == 1, 'delete_many')
end
run('bulk.ordered_and_unordered') do
  c2 = db['bulk']
  c2.drop
  r = c2.bulk_write([{ insert_one: { _id: 1 } }, { update_one: { filter: { _id: 1 }, update: { '$set' => { a: 1 } } } },
                     { replace_one: { filter: { _id: 1 }, replacement: { _id: 1, b: 1 } } }, { insert_one: { _id: 2 } }, { delete_one: { filter: { _id: 2 } } }])
  must(r.inserted_count == 2 && r.deleted_count == 1, 'bulk counts')
  begin
    c2.bulk_write([{ insert_one: { _id: 10 } }, { insert_one: { _id: 1 } }, { insert_one: { _id: 11 } }])
    raise 'no error'
  rescue Mongo::Error::BulkWriteError => e
    w = e.result['writeErrors']
    must(w.size == 1 && w[0]['index'] == 1 && w[0]['code'] == 11000, w)
  end
  must(c2.count_documents(_id: 11) == 0, 'ordered bulk went on after an error')
  begin
    c2.bulk_write([{ insert_one: { _id: 1 } }, { insert_one: { _id: 12 } }], ordered: false)
  rescue Mongo::Error::BulkWriteError
    nil
  end
  must(c2.count_documents(_id: 12) == 1, 'unordered bulk stopped')
end
run('cursor.getmore_and_close') do
  total = col.count_documents({})
  n = 0
  col.find({}, batch_size: 7).sort(_id: 1).each { n += 1 }
  must(n == total, "read #{n}")
  col.find({}, batch_size: 5).each { break } # leaves a cursor open; closed with the client
  must(col.aggregate([{ '$match' => {} }, { '$sort' => { _id: 1 } }], batch_size: 11).to_a.size == total, 'aggregate batches')
  must(col.find({}).batch_size(3).limit(100).to_a.size == 100, 'limit with small batches')
end
run('aggregate.group_out_lookup') do
  r = col.aggregate([{ '$group' => { _id: '$k', n: { '$sum' => 1 } } }, { '$sort' => { _id: 1 } }]).to_a
  must(r.size >= 2, r)
  col.aggregate([{ '$match' => { _id: { '$lte' => 10 } } }, { '$out' => 'agg_out' }]).to_a
  must(db['agg_out'].count_documents({}) > 0, '$out')
  j = col.aggregate([{ '$match' => { _id: 1 } }, { '$lookup' => { from: 'agg_out', localField: '_id', foreignField: '_id', as: 'j' } }]).to_a
  must(j.size == 1, '$lookup')
end
run('index.create_unique_dupkey') do
  ix = db['ix']
  ix.drop
  ix.insert_one(a: 1)
  ix.indexes.create_one({ a: 1 }, unique: true)
  must(ix.indexes.to_a.size == 2, 'indexes')
  begin
    ix.insert_one(a: 1)
    raise 'no duplicate key error'
  rescue Mongo::Error::OperationFailure => e
    must(e.code == 11000, e.code)
  end
  ix.indexes.drop_one('a_1')
  must(ix.indexes.to_a.size == 1, 'drop_one')
end
run('errors.codes_pass_through') do
  begin
    db.command(noSuchCommand: 1)
    raise 'no error'
  rescue Mongo::Error::OperationFailure => e
    must(e.code == 59, "CommandNotFound #{e.code}")
  end
  begin
    col.find('$badOperator' => 1).to_a
    raise 'no error'
  rescue Mongo::Error::OperationFailure => e
    must([2, 15].include?(e.code), "BadValue #{e.code}")
  end
  begin
    col.find({ '$where' => 'sleep(300) || true' }, max_time_ms: 50).to_a
    raise 'no error'
  rescue Mongo::Error::OperationFailure => e
    must(e.code == 50, "MaxTimeMSExpired #{e.code}")
  end
end
run('writeconcern.majority_and_w0') do
  db['wc'].drop
  wc = db['wc'].with(write_concern: { w: :majority, j: true })
  wc.insert_one(x: 1)
  db['wc'].with(write_concern: { w: 0 }).insert_one(x: 2)
  50.times { break if wc.count_documents(x: 2) == 1; sleep 0.1 }
  must(wc.count_documents(x: 2) == 1, 'the unacknowledged write did not arrive')
end

# ------------------------------------------------------------ sessions, transactions, retries
run('txn.commit_abort_callback') do
  a = db['txa']; b = db['txb']
  a.drop; b.drop
  a.insert_one(_id: 0); b.insert_one(_id: 0)
  s = c.start_session
  begin
    s.start_transaction(read_concern: { level: :snapshot }, write_concern: { w: :majority })
    a.insert_one({ _id: 1 }, session: s)
    b.insert_one({ _id: 1 }, session: s)
    must(a.count_documents({ _id: 1 }, session: s) == 1, 'read in transaction')
    s.commit_transaction
    must(a.count_documents(_id: 1) == 1 && b.count_documents(_id: 1) == 1, 'commit')
    s.start_transaction
    a.insert_one({ _id: 2 }, session: s)
    s.abort_transaction
    must(a.count_documents(_id: 2) == 0, 'abort')
    s.with_transaction do
      a.insert_one({ _id: 3 }, session: s)
      b.update_one({ _id: 1 }, { '$set' => { x: 1 } }, session: s)
    end
    must(a.count_documents(_id: 3) == 1, 'with_transaction')
  ensure
    s.end_session
  end
end
run('session.causal_secondary_preferred') do
  db['causal'].drop
  s = c.start_session(causal_consistency: true)
  begin
    c3 = db['causal'].with(read: { mode: :secondary_preferred }, read_concern: { level: :majority }, write_concern: { w: :majority })
    c3.insert_one({ _id: 1 }, session: s)
    must(!c3.find({ _id: 1 }, session: s).first.nil?, 'read your writes')
  ensure
    s.end_session
  end
end
retry_check = lambda do |spec|
  lambda do
    c4 = db['retry']
    c4.drop
    c4.insert_one(_id: 0)
    admin.command(configureFailPoint: 'failCommand', mode: { times: 1 }, data: spec)
    begin
      c4.insert_one(_id: 1)
    ensure
      admin.command(configureFailPoint: 'failCommand', mode: 'off')
    end
    must(c4.count_documents(_id: 1) == 1, 'the retried insert was not stored once')
  end
end
run('retry.write_after_error_6', &retry_check.call(failCommands: ['insert'], errorCode: 6, errorLabels: ['RetryableWriteError']))
run('retry.write_after_connection_closed', &retry_check.call(failCommands: ['insert'], closeConnection: true))

run('changestream.watch_resume') do
  cs = db['cs']
  cs.drop
  cs.insert_one(_id: 0)
  st = cs.watch([], full_document: 'updateLookup', max_await_time_ms: 500)
  evs = []
  begin
    st.try_next # starts the stream
    sleep 0.3
    cs.insert_one(_id: 1, v: 1)
    cs.update_one({ _id: 1 }, '$set' => { v: 2 })
    t = Time.now
    while evs.size < 2 && Time.now - t < 15
      e = st.try_next
      evs << e if e
    end
    must(evs.map { |e| e['operationType'] } == %w[insert update], evs.map { |e| e['operationType'] })
    must(evs[1]['fullDocument']['v'] == 2, 'updateLookup')
  ensure
    st.close
  end
  st2 = cs.watch([], resume_after: evs[1]['_id'], max_await_time_ms: 500)
  begin
    st2.try_next
    sleep 0.3
    cs.insert_one(_id: 2)
    e = nil
    t = Time.now
    while e.nil? && Time.now - t < 15
      e = st2.try_next
    end
    must(e && e['documentKey']['_id'] == 2, 'resume')
  ensure
    st2.close
  end
end
run('gridfs.1mb_roundtrip') do
  fs = db.fs
  data = SecureRandom.random_bytes(1024 * 1024 + 123)
  id = fs.upload_from_stream('f.bin', StringIO.new(data))
  o = StringIO.new
  o.set_encoding('BINARY')
  fs.download_to_stream(id, o)
  must(o.string.b == data.b, 'download differs')
  fs.delete(id)
end
run('large.10mb_doc_and_60mb_batch') do
  big = db['big']
  big.drop
  big.insert_one(_id: 1, p: 'x' * (10 * 1024 * 1024))
  must(big.find(_id: 1).first['p'].size == 10 * 1024 * 1024, '10 MB document')
  big.insert_many((0...60).map { |i| { _id: 100 + i, p: 'y' * (1024 * 1024) } })
  must(big.count_documents({}) == 61, 'big batch')
  must(big.find({}, batch_size: 20).to_a.size == 61, 'big cursor')
end
run('concurrency.32_threads') do
  cc = client('plain', '&maxPoolSize=50')
  cl = cc.database['conc']
  cl.drop
  errs = []
  ths = (0...32).map do |i|
    Thread.new do
      begin
        100.times { |j| cl.insert_one(t: i, j: j); cl.find(t: i, j: j).first }
      rescue Exception => e # rubocop:disable Lint/RescueException
        errs << e.inspect
      end
    end
  end
  ths.each(&:join)
  must(errs.empty?, errs.first)
  must(cl.count_documents({}) == 3200, 'count')
end

# ------------------------------------------------------------ secondary reads (the runner counts what the proxy sent where)
run('secondary_reads.uri_collection_preferred') do
  db['sec'].drop
  db['sec'].with(write_concern: { w: :majority }).insert_one(_id: 1)
  cu = client('plain', '&readPreference=secondary')
  sets = [[cu.database['sec'], 'sec-uri'], [db['sec'].with(read: { mode: :secondary }), 'sec-coll'],
          [db['sec'].with(read: { mode: :secondary_preferred }), 'sec-pref'], [db['sec'], 'sec-primary']]
  sets.each { |cl, cm| 20.times { cl.find({ _id: 1 }, comment: cm).to_a } }
end

# ------------------------------------------------------------ URI options
with_uri = lambda do |kind, extra = '', opts = {}|
  lambda do
    cl = client(kind, extra, opts)
    cl.use('admin').database.command(ping: 1)
    o = cl.database['opt']
    o.insert_one(kind: kind + extra)
    must(o.count_documents(kind: kind + extra) >= 1, 'read back')
  end
end
run('uri.directConnection', &with_uri.call('plain', '&directConnection=true'))
run('uri.two_hosts') do
  cl = Mongo::Client.new("mongodb://#{HOST}:27016,localhost:27016/#{DB}?#{TO}&appName=#{APP}")
  $opened << cl
  cl.database['opt'].insert_one(m: 1)
end
run('uri.compressors_zlib', &with_uri.call('plain', '&compressors=zlib'))
run('uri.serverApi_v1') do
  raise Skip, 'driver has no server_api option' if Gem::Version.new(Mongo::VERSION) < Gem::Version.new('2.15')
  cl = Mongo::Client.new(uri('plain'), server_api: { version: '1' })
  $opened << cl
  cl.database['opt'].insert_one(api: 1)
  cl.database['opt'].find(api: 1).first
end
run('uri.readConcern_writeConcern_retry_options', &with_uri.call('plain', '&retryReads=true&w=majority&readConcernLevel=majority&maxPoolSize=5&minPoolSize=1&maxIdleTimeMS=60000'))
run('refused.replicaSet_in_uri', true, &with_uri.call('plain', '&replicaSet=rs0'))
run('refused.loadBalanced_true', true, &with_uri.call('plain', '&loadBalanced=true'))

# ------------------------------------------------------------ authentication and TLS
run('auth.scram_sha256_explicit', &with_uri.call('auth', '&authMechanism=SCRAM-SHA-256'))
run('auth.default_mechanism_negotiated', &with_uri.call('auth'))
run('auth.wrong_password_rejected') do
  cl = Mongo::Client.new(uri('auth').sub('pw-app-0007', 'wrong'))
  $opened << cl
  begin
    cl.use('admin').database.command(ping: 1)
    raise 'login with a wrong password worked'
  rescue Mongo::Auth::Unauthorized, Mongo::Error::OperationFailure => e
    must(e.message =~ /auth/i || (e.respond_to?(:code) && e.code == 18), "login error: #{e.message}")
  end
end
run('auth.no_login_is_unauthorized') do
  cl = Mongo::Client.new("mongodb://#{HOST}:27017/#{DB}?#{TO}&appName=#{APP}")
  $opened << cl
  begin
    cl.database['x'].insert_one(a: 1)
    raise 'an unauthenticated write was accepted'
  rescue Mongo::Error::OperationFailure => e
    must(e.code == 13, "unauthorized #{e.code}")
  end
end
run('auth.scram_sha1_refused', true, &with_uri.call('auth', '&authMechanism=SCRAM-SHA-1'))
run('tls.server_tls', &with_uri.call('tls'))
run('tls.client_certificate', &with_uri.call('mtls'))
run('refused.mtls_without_client_certificate', true) do
  cl = Mongo::Client.new("mongodb://#{HOST}:27019/#{DB}?tls=true&tlsCAFile=#{CERTS}/ca.pem&#{TO}&appName=#{APP}")
  $opened << cl
  cl.use('admin').database.command(ping: 1)
end

puts JSON.generate('driver' => "ruby mongo #{Mongo::VERSION}", 'server' => server, 'app' => APP, 'ruby' => RUBY_VERSION)
$stdout.flush
$opened.each { |x| begin; x.close; rescue Exception; end } # rubocop:disable Lint/RescueException
begin; c.close; rescue Exception; end # rubocop:disable Lint/RescueException
exit! 0
