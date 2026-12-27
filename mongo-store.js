/* Copyright (c) 2010-2015 Richard Rodger, MIT License */
'use strict'

var _ = require('lodash')
var Mongo = require('mongodb')
var Dot = require('mongo-dot-notation')
var MongoClient = Mongo.MongoClient
var ObjectId = Mongo.ObjectId

var name = 'mongo-store'

/*
native$ = object => use object as query, no meta settings
native$ = array => use first elem as query, second elem as meta settings
*/

// Driver 4 runs callbacks inside a promise, so an error thrown by the caller's callback would
// become an unhandled rejection. nextTick keeps it an uncaught exception, as with driver 3.
function defer(cb) {
  return function(err, res) {
    process.nextTick(cb, err || null, res)
  }
}

function idstr(obj) {
  return obj && obj.toHexString ? obj.toHexString() : '' + obj
}

function makeid(hexstr) {
  if (_.isString(hexstr) && 24 === hexstr.length) {
    try {
      return ObjectId.createFromHexString(hexstr)
    } catch (e) {
      return hexstr
    }
  }

  return hexstr
}

function fixquery(qent, q) {
  var qq = {}

  if (!q.native$) {
    if (_.isString(q)) {
      qq = {
        _id: makeid(q)
      }
    } else if (_.isArray(q)) {
      qq = {
        _id: {
          $in: q.map(id => {
            return makeid(id)
          })
        }
      }
    } else {
      if (q.id) {
        if (Array.isArray(q.id)) {
          q._id = q.id.map(id => {
            return makeid(id)
          })
        } else {
          q._id = makeid(q.id)
        }

        delete q.id
      }

      for (var qp in q) {
        if (!qp.match(/\$$/)) {
          if (Array.isArray(q[qp])) {
            qq[qp] = { $in: q[qp] }
          } else {
            qq[qp] = q[qp]
          }
        }
      }
    }
  } else {
    qq = _.isArray(q.native$) ? q.native$[0] : q.native$
  }

  return qq
}

function projection(fields) {
  if (!_.isArray(fields)) return fields

  return fields.reduce(function(out, field) {
    out[field] = 1
    return out
  }, {})
}

function metaquery(qent, q) {
  var mq = {}

  if (!q.native$) {
    if (q.sort$) {
      for (var sf in q.sort$) break
      var sd = q.sort$[sf] < 0 ? 'descending' : 'ascending'
      mq.sort = [[sf, sd]]
    }

    if (q.limit$) {
      mq.limit = q.limit$ >= 0 ? Number(q.limit$) : 0
    }

    if (q.skip$) {
      mq.skip = q.skip$ >= 0 ? Number(q.skip$) : 0
    }

    if (q.fields$) {
      mq.projection = projection(q.fields$)
    }
  } else {
    mq = (_.isArray(q.native$) && q.native$[1]) || mq

    // Driver 4 ignores the old `fields` option and would return whole documents.
    if (mq.fields) {
      mq = _.omit(
        _.assign({ projection: projection(mq.fields) }, mq),
        'fields'
      )
    }
  }

  return mq
}

module.exports = function(opts) {
  var seneca = this
  var desc

  var dbinst = null
  var dbclient = null
  var collmap = {}

  function error(args, err, cb) {
    if (err) {
      seneca.log.error('entity', err, { store: name })
      cb(err)
      return true
    } else return false
  }

  function configure(conf, cb) {
    // defer connection
    // TODO: expose connection action
    if (!_.isUndefined(conf.connect) && !conf.connect) {
      return cb()
    }

    // Turn the hash into a mongo uri
    if (!conf.uri) {
      conf.uri = 'mongodb://'
      conf.uri += conf.username ? conf.username : ''
      conf.uri += conf.password ? ':' + conf.password + '@' : ''
      conf.uri += conf.host || conf.server
      conf.uri += conf.port ? ':' + conf.port : ':27017'
    }

    conf.db = conf.db || conf.name
    conf.options = conf.options || {}
    // Connect using the URI
    MongoClient.connect(
      conf.uri,
      conf.options,
      defer(function(err, client) {
        if (err) {
          return seneca.die('connect', err, conf)
        }
        dbclient = client
        // Set the instance to use throughout the plugin
        dbinst = client.db(conf.db)
        seneca.log.debug('init', 'db open', conf.db)
        cb(null)
      })
    )
  }

  function getcoll(args, ent, cb) {
    var canon = ent.canon$({ object: true })

    var collname = (canon.base ? canon.base + '_' : '') + canon.name

    if (!collmap[collname]) {
      try {
        collmap[collname] = dbinst.collection(collname)
      } catch (err) {
        error(args, err, cb)
        return
      }
    }

    cb(null, collmap[collname])
  }

  // find() throws on a bad option instead of passing it to the callback
  function findall(coll, qq, mq, cb) {
    try {
      coll.find(qq, mq).toArray(cb)
    } catch (err) {
      cb(err)
    }
  }

  var store = {
    name: name,

    close: function(args, cb) {
      if (dbclient) {
        dbclient.close(defer(cb))
      } else return cb()
    },

    save: function(args, cb) {
      var ent = args.ent

      var update = !!ent.id

      getcoll(args, ent, function(err, coll) {
        if (!error(args, err, cb)) {
          var entp = {}

          var fields = ent.fields$()
          fields.forEach(function(field) {
            entp[field] = ent[field]
          })

          if (!update) {
            var id
            if (undefined !== ent.id$) {
              id = ent.id$
            } else if (opts.generate_id) {
              id = opts.generate_id(ent)
            }

            entp._id = makeid(id)

            // Driver 3 refused to insert keys that start with $ or contain a dot. Driver 4 does
            // not check, so check here.
            try {
              Mongo.BSON.serialize(entp, { checkKeys: true })
            } catch (err) {
              error(args, err, cb)
              return
            }

            // insertOne sets entp._id when it is missing
            coll.insertOne(
              entp,
              defer(function(err) {
                if (!error(args, err, cb)) {
                  entp.id = idstr(entp._id)
                  delete entp._id
                  var fent = ent.make$(_.cloneDeep(entp))
                  seneca.log.debug('save/insert', ent, desc)
                  cb(null, fent)
                }
              })
            )
          } else {
            var q = { _id: makeid(ent.id) }
            delete entp.id

            var shouldMerge = true
            if (opts.merge !== false && ent.merge$ === false) {
              shouldMerge = false
            }
            if (opts.merge === false && ent.merge$ !== true) {
              shouldMerge = false
            }

            var set = entp
            var func = 'replaceOne'

            if (shouldMerge) {
              set = Dot.flatten(entp)
              func = 'updateOne'
            }

            coll[func](
              q,
              set,
              { upsert: true },
              defer(function(err) {
                if (!error(args, err, cb)) {
                  seneca.log.debug('save/update', ent, desc)
                  coll.findOne(
                    q,
                    {},
                    defer(function(err, entu) {
                      if (!error(args, err, cb)) {
                        var fent = null
                        if (entu) {
                          entu.id = idstr(entu._id)
                          delete entu._id
                          fent = ent.make$(_.cloneDeep(entu))
                        }
                        cb(null, fent)
                      }
                    })
                  )
                }
              })
            )
          }
        }
      })
    },

    load: function(args, cb) {
      var qent = args.qent
      var q = args.q

      getcoll(args, qent, function(err, coll) {
        if (!error(args, err, cb)) {
          var mq = metaquery(qent, q)
          var qq = fixquery(qent, q)

          coll.findOne(
            qq,
            mq,
            defer(function(err, entp) {
              if (!error(args, err, cb)) {
                var fent = null
                if (entp) {
                  entp.id = idstr(entp._id)
                  delete entp._id
                  fent = qent.make$(entp)
                }
                seneca.log.debug('load', q, fent, desc)
                cb(null, fent)
              }
            })
          )
        }
      })
    },

    list: function(args, cb) {
      var qent = args.qent
      var q = args.q

      getcoll(args, qent, function(err, coll) {
        if (!error(args, err, cb)) {
          var mq = metaquery(qent, q)
          var qq = fixquery(qent, q)

          findall(
            coll,
            qq,
            mq,
            defer(function(err, docs) {
              if (!error(args, err, cb)) {
                var list = docs.map(function(entp) {
                  entp.id = idstr(entp._id)
                  delete entp._id
                  return qent.make$(entp)
                })
                seneca.log.debug('list', q, list.length, list[0], desc)
                cb(null, list)
              }
            })
          )
        }
      })
    },

    remove: function(args, cb) {
      var qent = args.qent
      var q = args.q

      var all = q.all$ // default false
      var load = _.isUndefined(q.load$) ? false : q.load$ // default false

      getcoll(args, qent, function(err, coll) {
        if (!error(args, err, cb)) {
          var qq = fixquery(qent, q)
          var mq = metaquery(qent, q)

          if (all) {
            findall(
              coll,
              qq,
              mq,
              defer(function(err, docs) {
                if (!error(args, err, cb)) {
                  var toDelete = docs.map(function(entp) {
                    return entp._id
                  })
                  coll.deleteMany(
                    { _id: { $in: toDelete } },
                    defer(function(err) {
                      seneca.log.debug('remove/all', q, desc)
                      cb(err, null)
                    })
                  )
                }
              })
            )
          } else {
            coll.findOne(
              qq,
              mq,
              defer(function(err, entp) {
                if (!error(args, err, cb)) {
                  if (entp) {
                    coll.deleteOne(
                      { _id: entp._id },
                      {},
                      defer(function(err) {
                        seneca.log.debug('remove/one', q, entp, desc)
                        var ent = load ? entp : null
                        cb(err, ent)
                      })
                    )
                  } else cb(null)
                }
              })
            )
          }
        }
      })
    },

    native: function(args, done) {
      dbinst.collection('seneca').findOne(
        {},
        {},
        defer(function(err) {
          if (!error(args, err, done)) {
            done(null, dbinst)
          }
        })
      )
    }
  }

  var meta = seneca.store.init(seneca, opts, store)
  desc = meta.desc

  seneca.add({ init: store.name, tag: meta.tag }, function(args, done) {
    configure(opts, function(err) {
      if (err)
        return seneca.die('store', err, { store: store.name, desc: desc })
      return done()
    })
  })

  return { name: store.name, tag: meta.tag }
}
