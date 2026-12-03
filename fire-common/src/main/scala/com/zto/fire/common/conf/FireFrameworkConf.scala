/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package com.zto.fire.common.conf

import com.zto.fire.common.enu.ErrorTolerance
import com.zto.fire.common.util.{DateFormatUtils, PropUtils}
import org.apache.commons.lang3.StringUtils

/**
 * Fire框架相关配置
 *
 * @author ChengLong
 * @since 1.1.0
 * @create 2020-07-13 14:54
 */
private[fire] object FireFrameworkConf {
  // fire版本号
  lazy val FIRE_VERSION = "fire.version"
  lazy val DRIVER_CLASS_NAME = "driver.class.name"
  lazy val FIRE_JOB_RUN_MODE = "fire.job.run.mode"
  // fire内置线程池大小
  lazy val FIRE_THREAD_POOL_SIZE = "fire.thread.pool.size"
  // fire内置定时任务线程池大小
  lazy val FIRE_THREAD_POOL_SCHEDULE_SIZE = "fire.thread.pool.schedule.size"
  // 是否启用fire框架restful服务
  lazy val FIRE_REST_ENABLE = "fire.rest.enable"
  lazy val FIRE_REST_URL_HOSTNAME = "fire.rest.url.hostname"
  lazy val FIRE_CONF_DEPLOY_ENGINE = "fire.conf.deploy.engine"
  lazy val FIRE_ENGINE_CONF_HELPER = "com.zto.fire.core.sync.SyncEngineConfHelper"
  // rest接口权限认证
  lazy val FIRE_REST_FILTER_ENABLE = "fire.rest.filter.enable"
  // 用于配置是否关闭fire内置的所有累加器
  lazy val FIRE_ACC_ENABLE = "fire.acc.enable"
  // 日志累加器开关
  lazy val FIRE_ACC_LOG_ENABLE = "fire.acc.log.enable"
  // 多值累加器开关
  lazy val FIRE_ACC_MULTI_COUNTER_ENABLE = "fire.acc.multi.counter.enable"
  // 多时间维度累加器开关
  lazy val FIRE_ACC_MULTI_TIMER_ENABLE = "fire.acc.multi.timer.enable"
  // env累加器开关
  lazy val FIRE_ACC_ENV_ENABLE = "fire.acc.env.enable"
  // fire框架埋点日志开关，当关闭后，埋点的日志将不再被记录到日志累加器中，并且也不再打印
  lazy val FIRE_LOG_ENABLE = "fire.log.enable"
  // 用于限定fire框架中sql日志的字符串长度
  lazy val FIRE_LOG_SQL_LENGTH = "fire.log.sql.length"
  // fire框架rest接口服务最大线程数
  lazy val FIRE_RESTFUL_MAX_THREAD = "fire.restful.max.thread"
  lazy val FIRE_CONNECTOR_SHUTDOWN_HOOK_ENABLE = "fire.connector.shutdown_hook.enable"
  // 用于配置是否抛弃配置中心独立运行
  lazy val FIRE_CONFIG_CENTER_ENABLE = "fire.config_center.enable"
  // 配置文件列表
  lazy val FILRE_CONFIG_FILES = "fire.config.files"
  // 本地运行环境下（Windows、Mac）是否调用配置中心接口获取配置信息
  lazy val FIRE_CONFIG_CENTER_LOCAL_ENABLE = "fire.config_center.local.enable"
  // 配置中心接口调用秘钥
  lazy val FIRE_CONFIG_CENTER_SECRET = "fire.config_center.register.conf.secret"
  // 任务的唯一id标识，由提交任务时通过平台下传指定
  lazy val FIRE_CONFIG_CENTER_APP_ID = "fire.config_center.app.id"
  // fire框架restful端口冲突重试次数
  lazy val FIRE_RESTFUL_PORT_RETRY_NUM = "fire.restful.port.retry_num"
  // fire框架restful端口冲突重试时间（ms）
  lazy val FIRE_RESTFUL_PORT_RETRY_DURATION = "fire.restful.port.retry_duration"
  lazy val FIRE_REST_SERVER_SECRET = "fire.rest.server.secret"
  lazy val FIRE_LOG_LEVEL_CONF_PREFIX = "fire.log.level.conf."
  lazy val FIRE_ARTHAS_CONF_PREFIX = "fire.analysis.arthas.conf."
  lazy val FIRE_USER_COMMON_CONF = "fire.user.common.conf"
  // 日志记录器保留最少的记录数
  lazy val FIRE_ACC_LOG_MIN_SIZE = "fire.acc.log.min.size"
  // 日志记录器保留最多的记录数
  lazy val FIRE_ACC_LOG_MAX_SIZE = "fire.acc.log.max.size"
  // env累加器保留最多的记录数
  lazy val FIRE_ACC_ENV_MAX_SIZE = "fire.acc.env.max.size"
  // env累加器保留最少的记录数
  lazy val FIRE_ACC_ENV_MIN_SIZE = "fire.acc.env.min.size"
  // timer累加器保留最大的记录数
  lazy val FIRE_ACC_TIMER_MAX_SIZE = "fire.acc.timer.max.size"
  // timer累加器清理几小时之前的记录
  lazy val FIRE_ACC_TIMER_MAX_HOUR = "fire.acc.timer.max.hour"
  // 定时调度任务黑名单（定时任务方法名），以逗号分隔
  lazy val FIRE_SCHEDULER_BLACKLIST = "fire.scheduler.blacklist"
  // 用于配置是否启用任务定时调度
  lazy val FIRE_TASK_SCHEDULE_ENABLE = "fire.task.schedule.enable"
  // quartz最大线程池大小
  lazy val FIRE_QUARTZ_MAX_THREAD = "fire.quartz.max.thread"
  // fire框架restful地址
  lazy val FIRE_REST_URL = "fire.rest.url"
  lazy val FIRE_SHUTDOWN_EXIT = "fire.shutdown.auto.exit"
  // print记录数限制
  lazy val FIRE_PRINT_LIMIT = "fire.print.limit"
  lazy val FIRE_HIVE_METASTORE_URL_RANDOM_ENABLE = "fire.hive.metastore.url.random.enable"
  // 配置中心生产环境注册地址
  lazy val FIRE_CONFIG_CENTER_REGISTER_CONF_PROD_ADDRESS = "fire.config_center.register.conf.prod.address"
  // 配置中心测试环境注册地址
  lazy val FIRE_CONFIG_CENTER_REGISTER_CONF_TEST_ADDRESS = "fire.config_center.register.conf.test.address"
  // 配置中心接口header key
  lazy val FIRE_CONFIG_CENTER_REGISTER_CONF_ZDP_HEADER_KEY = "fire.config_center.register.conf.zdp.header.key"
  // 配置中心接口header value
  lazy val FIRE_CONFIG_CENTER_REGISTER_CONF_ZDP_HEADER_VALUE = "fire.config_center.register.conf.zdp.header.value"
  // 配置打印黑名单，配置项以逗号分隔
  lazy val FIRE_CONF_PRINT_BLACKLIST = "fire.conf.print.blacklist"
  // 是否启用动态配置功能
  lazy val FIRE_DYNAMIC_CONF_ENABLE = "fire.dynamic.conf.enable"
  // 是否打印配置信息
  lazy val FIRE_CONF_SHOW_ENABLE = "fire.conf.show.enable"
  // 是否将fire restful地址以日志形式打印
  lazy val FIRE_REST_URL_SHOW_ENABLE = "fire.rest.url.show.enable"
  lazy val SPARK_STREAMING_CONF_FILE = "spark-streaming"
  lazy val SPARK_STRUCTURED_STREAMING_CONF_FILE = "structured-streaming"
  lazy val SPARK_CORE_CONF_FILE = "spark-core"
  lazy val FLINK_CONF_FILE = "flink"
  lazy val FLINK_STREAMING_CONF_FILE = "flink-streaming"
  lazy val FLINK_BATCH_CONF_FILE = "flink-batch"
  lazy val FIRE_DEPLOY_CONF_ENABLE = "fire.deploy_conf.enable"
  lazy val FIRE_EXCEPTION_BUS_SIZE = "fire.exception_bus.size"
  lazy val FIRE_LINEAGE_ENABLE = "fire.lineage.enable"
  lazy val FIRE_LINEAGE_API_ENABLE = "fire.lineage.api.enable"
  lazy val FIRE_LINEAGE_COLUMN_ENABLE = "fire.lineage.column.enable"
  lazy val FIRE_LINEAGE_DEBUG_ENABLE = "fire.lineage.debug.enable"
  lazy val FIRE_LINEAGE_DEBUG_PRINT_ENABLE = "fire.lineage.debug.print"
  lazy val FIRE_HBASE_PRINT_ENABLE = "fire.hbase.debug.print"
  lazy val FIRE_LINEAGE_COLLECT_SQL_ENABLE = "fire.lineage.collect_sql.enable"
  lazy val FIRE_LINEAGE_RUN_COUNT = "fire.lineage.run.count"
  lazy val FIRE_LINEAGE_MAX_SIZE = "fire.lineage.max.size"
  lazy val FIRE_LINEAGE_RUN_INITIAL_DELAY = "fire.lineage.run.initialDelay"
  lazy val FIRE_LINEAGE_RUN_PERIOD = "fire.lineage.run.period"
  lazy val FIRE_LINEAGE_DATASOURCE_MAP = "fire.lineage.datasource.map."
  lazy val FIRE_LINEAGE_SEND_MQ_ENABLE = "fire.lineage.send.mq.enable"
  lazy val FIRE_LINEAGE_SEND_MQ_URL = "fire.lineage.send.mq.url"
  lazy val FIRE_LINEAGE_SEND_MQ_TOPIC = "fire.lineage.send.mq.topic"
  lazy val FIRE_LINEAGE_ACTIVE_STAGE_THRESHOLD = "fire.lineage.active.stage.threshold"
  lazy val FIRE_LINEAGE_DISTRIBUTE_COLLECT_PERIOD = "fire.lineage.distribute.collect.period"
  lazy val FIRE_LINEAGE_SHUTDOWN_SLEEP = "fire.lineage.shutdown.sleep"
  lazy val FIRE_CONF_ADAPTIVE_PREFIX = "fire.conf.adaptive.prefix"
  lazy val FIRE_ANALYSIS_ARTHAS_ENABLE = "fire.analysis.arthas.enable"
  lazy val FIRE_ANALYSIS_ARTHAS_CONTAINER_ENABLE = "fire.analysis.arthas.container.enable"
  lazy val FIRE_ANALYSIS_ARTHAS_TUNNEL_SERVER_URL = "fire.analysis.arthas.tunnel_server.url"
  lazy val FIRE_ARTHAS_LAUNCHER = "fire.analysis.arthas.launcher"
  lazy val FIRE_ENV_LOCAL = "fire.env.local"
  lazy val FIRE_CONF_ANNO_MANAGER_CLASS = "fire.conf.anno.manager.class"
  lazy val FIRE_CONF_ANNOTATION = "fire.conf.annotation.enable"
  lazy val FIRE_ANALYSIS_LOG_EXCEPTION_STACK_ENABLE = "fire.analysis.log.exception.stack.enable"
  lazy val FIRE_ANALYSIS_LOG_EXCEPTION_SEND_MAX_RETIRES = "fire.analysis.log.exception.send.maxRetires"
  lazy val FIRE_ANALYSIS_LOG_EXCEPTION_SEND_TIMEOUT = "fire.analysis.log.exception.send.timeout"
  lazy val FIRE_ANALYSIS_LOG_EXCEPTION_SEND_MQ_URL = "fire.analysis.log.exception.send.mq.url"
  lazy val FIRE_ANALYSIS_LOG_EXCEPTION_SEND_MQ_TOPIC = "fire.analysis.log.exception.send.mq.topic"
  lazy val FIRE_ANALYSIS_LOG_EXCEPTION_SEND_MQ_MESSAGE_MAX_SIZE = "fire.analysis.log.exception.send.mq.message.max.size"
  lazy val FIRE_JOB_AUTO_START = "fire.job.autoStart"
  lazy val FIRE_ACC_SYNC_MAX_SIZE = "fire.acc.sync.max.size"
  lazy val FIRE_SQL_CONF_PREFIX = "fire.sql_conf."
  lazy val FIRE_SQL_CONF_PREFIX2 = "sql.conf."
  lazy val HIVE_CONF_PREFIX = "hive.conf."
  lazy val FIRE_CONSUMER_OFFSET_INFO = "fire.consumer.offsets"
  lazy val FIRE_CONSUMER_OFFSET_EXPORT_ENABLE = "fire.consumer.offset.export.enable"
  lazy val FIRE_CONSUMER_OFFSET_EXPORT_MQ_URL = "fire.consumer.offset.export.mq.url"
  lazy val FIRE_CONSUMER_OFFSET_EXPORT_MQ_TOPIC = "fire.consumer.offset.export.mq.topic"
  lazy val FIRE_DEBUG_CLASS_CODE_RESOURCE = "fire.debug.class.code.resource"
  lazy val FIRE_DISTRIBUTE_EXECUTE_ENABLE = "fire.distribute.execute.enable"
  lazy val FIRE_DISTRIBUTE_EXECUTE_CLASS = "fire.distribute.execute.class"
  lazy val FIRE_ERROR_TOLERANCE_LEVEL = "fire.error.tolerance.level"
  lazy val FIRE_ERROR_TOLERANCE_THRESHOLD = "fire.error.tolerance.threshold"
  lazy val FIRE_DEBUG_SHUTDOWN_SLEEP = "fire.debug.shutdown.sleep"
  lazy val FIRE_CONTAINER_MONITOR_ENABLE = "fire.container.monitor.enable"
  lazy val FIRE_CONTAINER_MONITOR_INTERVAL = "fire.container.monitor.interval"
  lazy val FIRE_CONTAINER_MONITOR_PMEM_RATIO = "fire.container.monitor.pmem.ratio"
  lazy val FIRE_CONTAINER_MONITOR_VMEM_RATIO = "fire.container.monitor.vmem.ratio"
  lazy val FIRE_PAIMON_COMMON_CONF_FILE = "paimon.properties"
  lazy val CMD_CONF_OVERWRITE_PREFIX = "conf.overwrite."
  lazy val FIRE_ENCRYPT_PRIVATE_KEY_PROD = "fire.encrypt.private.key.prod"
  lazy val FIRE_ENCRYPT_PRIVATE_KEY_TEST = "fire.encrypt.private.key.test"
  lazy val FIRE_SHARED_THREAD_POOL_MAX_SIZE = "fire.shared.threadPool.size"
  lazy val FIRE_TRACE_CODE_TRACE_ENABLE = "fire.trace.codeTrace.enable"
  lazy val FIRE_TRACE_CODE_TRACE_CLASS = "fire.trace.codeTrace.class"
  lazy val FIRE_TRACE_CODE_TRACE_THRESHOLD_MS = "fire.trace.codeTrace.thresholdMs"
  lazy val FIRE_TRACE_CODE_STANDARD_ENABLE = "fire.trace.codeStandard.enable"
  lazy val FIRE_TRACE_CODE_STANDARD_API = "fire.trace.codeStandard.api"
  lazy val FIRE_TRACE_CODE_STANDARD_DURATION_MIN = "fire.trace.codeStandard.durationMin"
  lazy val FIRE_TRACE_CODE_STANDARD_AUTO_EXIT = "fire.trace.codeStandard.autoExit"
  lazy val FIRE_TRACE_CODE_STANDARD_STACK_SCAN_DEPTH = "fire.trace.codeStandard.stackScanDepth"
  lazy val FIRE_TRACE_CODE_STANDARD_RUN_INITIAL_DELAY = "fire.trace.codeStandard.run.initialDelay"
  lazy val FIRE_TRACE_CODE_STANDARD_RUN_PERIOD = "fire.trace.codeStandard.run.period"
  lazy val FIRE_TRACE_CODE_STANDARD_RUN_COUNT = "fire.trace.codeStandard.run.count"
  lazy val FIRE_TRACE_CODE_STANDARD_SEND_MQ_URL = "fire.trace.codeStandard.send.mq.url"
  lazy val FIRE_TRACE_CODE_STANDARD_SEND_MQ_TOPIC = "fire.trace.codeStandard.send.mq.topic"
  lazy val FIRE_TRACE_LAUNCHER = "fire.trace.launcher"

  // 线程诊断分析总开关
  lazy val FIRE_THREAD_ANALYSIS_ENABLE = "fire.analysis.thread.enable"
  // 线程分析的执行频率
  lazy val FIRE_THREAD_ANALYSIS_INTERVAL = "fire.analysis.thread.interval"
  // 是否检测线程死锁
  lazy val FIRE_THREAD_ANALYSIS_DEADLOCK_ENABLE = "fire.analysis.thread.deadlock.enable"
  // 检测到线程死锁是否退出container
  lazy val FIRE_THREAD_ANALYSIS_DEADLOCK_EXIT_ENABLE = "fire.analysis.thread.deadlock.exit.enable"
  // 检测到死锁后持续多久（ms）触发 JVM 退出
  lazy val FIRE_THREAD_ANALYSIS_DEADLOCK_EXIT_DELAY = "fire.analysis.thread.deadlock.exit.delay"
  // 是否检测线程夯住
  lazy val FIRE_THREAD_ANALYSIS_HANG_ENABLE = "fire.analysis.thread.hang.enable"
  // 检测哪些夯住的线程
  lazy val FIRE_THREAD_ANALYSIS_HANG_NAMES = "fire.analysis.thread.hang.names"
  // 检测到线程夯住是否退出container
  lazy val FIRE_THREAD_ANALYSIS_HANG_EXIT_ENABLE = "fire.analysis.thread.hang.exit.enable"
  // 夯住线程命中后持续多久（ms）触发 JVM 退出
  lazy val FIRE_THREAD_ANALYSIS_HANG_EXIT_DELAY = "fire.analysis.thread.hang.exit.delay"
  // 检测哪些线程状态（BLOCKED/RUNNABLE等）
  lazy val FIRE_THREAD_ANALYSIS_HANG_STATES = "fire.analysis.thread.hang.states"
  // 夯住线程堆栈关键字，多个以分号分隔
  lazy val FIRE_THREAD_ANALYSIS_HANG_STACK_KEYWORDS = "fire.analysis.thread.hang.stack.keywords"

  /**
   * 用于jdbc url的识别，当无法通过driver class识别数据源时，将从url中的端口号进行区分
   * 不同数据配置使用统一的前缀：fire.lineage.datasource.map.
   */
  def lineageDatasourceMap: Map[String, String] = PropUtils.sliceKeys(this.FIRE_LINEAGE_DATASOURCE_MAP)
  // 获取当前任务的rest server访问地址
  lazy val fireRestUrl = PropUtils.getString(this.FIRE_REST_URL, "")
  // 是否启用hostname作为fire rest url
  lazy val restUrlHostname = PropUtils.getBoolean(this.FIRE_REST_URL_HOSTNAME, false)
  // 不同引擎配置获取具体的实现
  lazy val confDeployEngine = PropUtils.getString(this.FIRE_CONF_DEPLOY_ENGINE, "")
  // 定时解析埋点SQL的执行频率（s）
  def lineageRunPeriod: Int = PropUtils.getInt(this.FIRE_LINEAGE_RUN_PERIOD, 5)
  // 定时解析埋点SQL的初始延迟（s）
  def lineageRunInitialDelay: Int = PropUtils.getInt(this.FIRE_LINEAGE_RUN_INITIAL_DELAY, 5)
  // 用于存放埋点的队列最大大小，超过该大小将会被丢弃
  def lineageMaxSize: Int = PropUtils.getInt(this.FIRE_LINEAGE_MAX_SIZE, 500)
  // 异步解析血缘线程执行的次数
  def lineageRunCount: Int = PropUtils.getInt(this.FIRE_LINEAGE_RUN_COUNT, 36000)
  // 是否开启实时血缘埋点
  def lineageEnable: Boolean = PropUtils.getBoolean(this.FIRE_LINEAGE_ENABLE, true)
  // 是否开启 Fire API 使用血缘采集（依赖 fire.lineage.enable，默认开启）
  def lineageApiEnable: Boolean = PropUtils.getBoolean(this.FIRE_LINEAGE_API_ENABLE, true)
  // 是否采集字段信息
  def lineageColumnEnable: Boolean = PropUtils.getBoolean(this.FIRE_LINEAGE_COLUMN_ENABLE, false)
  // 是否开启实时血缘debug模式
  def lineageDebugEnable: Boolean = PropUtils.getBoolean(this.FIRE_LINEAGE_DEBUG_ENABLE, false)
  // 打印血缘json到stdout
  def lineageDebugPrintEnable: Boolean = PropUtils.getBoolean(this.FIRE_LINEAGE_DEBUG_PRINT_ENABLE, false)
  // hbase耗时日志
  def hbaseLogPrintEnable: Boolean = PropUtils.getBoolean(this.FIRE_HBASE_PRINT_ENABLE, true)
  // 禁用血缘采集
  def disableLineage(): Unit = PropUtils.setProperty(this.FIRE_LINEAGE_ENABLE, "false")
  def lineageCollectSQLEnable: Boolean = PropUtils.getBoolean(this.FIRE_LINEAGE_COLLECT_SQL_ENABLE, true)
  def lineageSendMqEnable: Boolean = PropUtils.getBoolean(this.FIRE_LINEAGE_SEND_MQ_ENABLE, false)
  lazy val lineageMQUrl = {
    val url = PropUtils.getString(this.FIRE_LINEAGE_SEND_MQ_URL, "")
    FireKafkaConf.kafkaBrokers(url)
  }
  lazy val lineageTopic = PropUtils.getString(this.FIRE_LINEAGE_SEND_MQ_TOPIC)
  // 当任务退出前睡眠多久以保障血缘的解析（s）
  lazy val lineageShutdownSleep = PropUtils.getInt(this.FIRE_LINEAGE_SHUTDOWN_SLEEP, 5)
  // 血缘分布式采集频率
  lazy val lineageDistributeCollectPeriod = PropUtils.getInt(this.FIRE_LINEAGE_DISTRIBUTE_COLLECT_PERIOD, 120)
  // 血缘采集stage触发的阈值，当活跃的stage少于该阈值时会被触发
  lazy val lineageActiveStageThreshold = PropUtils.getInt(this.FIRE_LINEAGE_ACTIVE_STAGE_THRESHOLD, 2)
  // 每个jvm实例内部queue用于存放异常对象数最大大小，避免队列过大造成内存溢出
  lazy val exceptionBusSize = PropUtils.getInt(this.FIRE_EXCEPTION_BUS_SIZE, 1000)
  // 是否将配置同步到executor、taskmanager端
  lazy val deployConf = PropUtils.getBoolean(this.FIRE_DEPLOY_CONF_ENABLE, true)
  // fire内置线程池大小
  lazy val threadPoolSize = PropUtils.getInt(this.FIRE_THREAD_POOL_SIZE, 5)
  // fire内置定时任务线程池大小
  lazy val threadPoolSchedulerSize = PropUtils.getInt(this.FIRE_THREAD_POOL_SCHEDULE_SIZE, 5)
  // 自适应前缀，调用getOriginalProperty避免栈溢出
  lazy val adaptivePrefix = PropUtils.getOriginalProperty(this.FIRE_CONF_ADAPTIVE_PREFIX).toBoolean
  // 用户公共配置文件列表
  lazy val userCommonConf = PropUtils.getString(this.FIRE_USER_COMMON_CONF, "").split(",").map(conf => conf.trim).toList
  // fire接口认证秘钥
  lazy val restServerSecret = PropUtils.getString(this.FIRE_REST_SERVER_SECRET)
  // 用于配置是否在调用shutdown后主动退出jvm进程
  lazy val shutdownExit = PropUtils.getBoolean(this.FIRE_SHUTDOWN_EXIT, false)
  // 是否启用为connector注册shutdown hook，当jvm退出前close
  lazy val connectorShutdownHookEnable = PropUtils.getBoolean(this.FIRE_CONNECTOR_SHUTDOWN_HOOK_ENABLE, false)
  // 用于指定当前运行环境是否为local模式（主要用于flink-shell的本地配置文件加载）
  lazy val localEnv = PropUtils.getBoolean(this.FIRE_ENV_LOCAL, false)
  // 当jvm退出前睡眠指定的时间（ms)
  lazy val shutdownSleep = PropUtils.getLong(this.FIRE_DEBUG_SHUTDOWN_SLEEP, 5000L)

  // fire日志打印黑名单
  lazy val fireConfBlackList: Set[String] = {
    val blacklist = PropUtils.getString(this.FIRE_CONF_PRINT_BLACKLIST, "")
    if (StringUtils.isNotBlank(blacklist)) blacklist.split(",").toSet else Set.empty
  }

  // 获取driver的class name
  lazy val driverClassName = PropUtils.getString(this.DRIVER_CLASS_NAME)
  // 是否打印配置信息
  lazy val fireConfShow: Boolean = PropUtils.getBoolean(this.FIRE_CONF_SHOW_ENABLE, false)
  // 任务运行模式
  lazy val fireJobRunMode: String = PropUtils.getString(this.FIRE_JOB_RUN_MODE, "auto")
  // 是否将restful地址以日志方式打印
  lazy val fireRestUrlShow: Boolean = PropUtils.getBoolean(this.FIRE_REST_URL_SHOW_ENABLE, false)
  // 获取动态配置参数
  lazy val dynamicConf: Boolean = PropUtils.getBoolean(this.FIRE_DYNAMIC_CONF_ENABLE, true)

  // 用于获取fire版本号
  lazy val fireVersion = PropUtils.getString(this.FIRE_VERSION, "1.0.0")
  // quartz最大线程池大小
  lazy val quartzMaxThread = PropUtils.getString(this.FIRE_QUARTZ_MAX_THREAD, "8")
  // 用于设置是否启用任务定时调度
  lazy val scheduleEnable = PropUtils.getBoolean(this.FIRE_TASK_SCHEDULE_ENABLE, true)
  // 定时任务黑名单，配置的value为方法名，多个以逗号分隔
  def schedulerBlackList: String = PropUtils.getString(this.FIRE_SCHEDULER_BLACKLIST, "")
  // env累加器开关
  lazy val accEnvEnable = PropUtils.getBoolean(this.FIRE_ACC_ENV_ENABLE, true)
  // 是否启用Fire内置的restful服务
  lazy val restEnable = PropUtils.getBoolean(this.FIRE_REST_ENABLE, true)
  // rest接口权限认证
  lazy val restFilter = PropUtils.getBoolean(this.FIRE_REST_FILTER_ENABLE, true)
  // 是否关闭fire内置的所有累加器
  lazy val accEnable = PropUtils.getBoolean(this.FIRE_ACC_ENABLE, true)
  // 日志累加器开关
  lazy val accLogEnable = PropUtils.getBoolean(this.FIRE_ACC_LOG_ENABLE, true)
  // 多值累加器开关
  lazy val accMultiCounterEnable = PropUtils.getBoolean(this.FIRE_ACC_MULTI_COUNTER_ENABLE, true)
  // 多时间维度累加器开关
  lazy val accMultiTimerEnable = PropUtils.getBoolean(this.FIRE_ACC_MULTI_TIMER_ENABLE, true)
  // fire框架埋点日志开关
  lazy val logEnable = PropUtils.getBoolean(this.FIRE_LOG_ENABLE, true)
  // 用于限定fire框架中sql日志的字符串长度
  lazy val logSqlLength = PropUtils.getInt(this.FIRE_LOG_SQL_LENGTH, 50)
  // 配置中心生产环境注册地址
  lazy val configCenterProdAddress = PropUtils.getString(this.FIRE_CONFIG_CENTER_REGISTER_CONF_PROD_ADDRESS, "")
  // 配置中心测试环境注册地址
  lazy val configCenterTestAddress = PropUtils.getString(this.FIRE_CONFIG_CENTER_REGISTER_CONF_TEST_ADDRESS)
  // 配置中心接口header key
  lazy val configCenterZdpHeaderKey = PropUtils.getString(this.FIRE_CONFIG_CENTER_REGISTER_CONF_ZDP_HEADER_KEY, "")
  // 配置中心接口header value
  lazy val configCenterZdpHeaderValue = PropUtils.getString(this.FIRE_CONFIG_CENTER_REGISTER_CONF_ZDP_HEADER_VALUE, "")
  // 任务的唯一标识
  lazy val configCenterAppId = PropUtils.getString(this.FIRE_CONFIG_CENTER_APP_ID)

  // fire框架rest接口服务最大线程数
  lazy val restfulMaxThread = PropUtils.getInt(this.FIRE_RESTFUL_MAX_THREAD, 5)
  // 用于配置是否抛弃配置中心独立运行
  lazy val configCenterEnable = PropUtils.getBoolean(this.FIRE_CONFIG_CENTER_ENABLE, true)
  // 本地运行环境下（Windows、Mac）是否调用配置中心接口获取配置信息
  lazy val configCenterLocalEnable = PropUtils.getBoolean(this.FIRE_CONFIG_CENTER_LOCAL_ENABLE, false)
  // 配置中心接口调用秘钥
  lazy val configCenterSecret = PropUtils.getString(this.FIRE_CONFIG_CENTER_SECRET, "")
  // fire框架restful端口冲突重试次数
  lazy val restfulPortRetryNum = PropUtils.getInt(this.FIRE_RESTFUL_PORT_RETRY_NUM, 3)
  // fire框架restful端口冲突重试时间（ms）
  lazy val restfulPortRetryDuration = PropUtils.getLong(this.FIRE_RESTFUL_PORT_RETRY_DURATION, 1000L)
  // 用于限定日志最少保存量，防止当日志量达到maxLogSize时频繁的进行clear操作
  lazy val minLogSize = PropUtils.getInt(this.FIRE_ACC_LOG_MIN_SIZE, 500).abs
  // 用于限定日志最大保存量，防止日志量过大，撑爆driver
  lazy val maxLogSize = PropUtils.getInt(this.FIRE_ACC_LOG_MAX_SIZE, 1000).abs
  // 用于限定运行时信息最少保存量，防止当运行时信息量达到maxEnvSize时频繁的进行clear操作
  lazy val minEnvSize = PropUtils.getInt(this.FIRE_ACC_ENV_MIN_SIZE, 100).abs
  // 用于限定运行时信息最大保存量，防止过大撑爆driver
  lazy val maxEnvSize = PropUtils.getInt(this.FIRE_ACC_ENV_MAX_SIZE, 500).abs
  // 用于限定最大保存量，防止数据量过大，撑爆driver
  lazy val maxTimerSize = PropUtils.getInt(this.FIRE_ACC_TIMER_MAX_SIZE, 1000).abs
  // 用于指定清理指定小时数之前的记录
  lazy val maxTimerHour = PropUtils.getInt(this.FIRE_ACC_TIMER_MAX_HOUR, 12).abs
  // print记录数限制
  lazy val printLimit = PropUtils.getLong(this.FIRE_PRINT_LIMIT, 1000000)
  // 是否启用hive metastore url的随机选择
  lazy val hiveMetastoreUrlRandomEnable = PropUtils.getBoolean(this.FIRE_HIVE_METASTORE_URL_RANDOM_ENABLE, true)
  // 是否启用arthas用于分析实时任务的性能
  lazy val arthasEnable = PropUtils.getBoolean(this.FIRE_ANALYSIS_ARTHAS_ENABLE, false) && StringUtils.isNotBlank(this.arthasTunnelServerUrl)
  // 是否在container端启动arthas
  lazy val arthasContainerEnable = PropUtils.getBoolean(this.FIRE_ANALYSIS_ARTHAS_CONTAINER_ENABLE, false)
  // arthas tunnel服务的地址
  lazy val arthasTunnelServerUrl = PropUtils.getString(this.FIRE_ANALYSIS_ARTHAS_TUNNEL_SERVER_URL)
  // arthas的参数
  def arthasConfMap: Map[String, String] = PropUtils.sliceKeys(this.FIRE_ARTHAS_CONF_PREFIX)
  // 动态获取最新的secret
  def dynamicKey: String = this.restServerSecret + this.driverClassName + DateFormatUtils.formatCurrentDate
  // arthas启动器
  lazy val arthasLauncher = PropUtils.getString(this.FIRE_ARTHAS_LAUNCHER)
  // 主键配置映射管理器子类实现
  lazy val annoManagerClass = PropUtils.getString(this.FIRE_CONF_ANNO_MANAGER_CLASS)
  // 是否启用基于注解的方式进行配置
  lazy val annoConfEnable = PropUtils.getBoolean(this.FIRE_CONF_ANNOTATION, true)
  // 是否启用异常堆栈采集
  def exceptionTraceEnable: Boolean = PropUtils.getBoolean(this.FIRE_ANALYSIS_LOG_EXCEPTION_STACK_ENABLE, false)
  // 异常堆栈发送MQ失败最大重试次数
  lazy val exceptionTraceSendMQMaxRetries = PropUtils.getInt(this.FIRE_ANALYSIS_LOG_EXCEPTION_SEND_MAX_RETIRES, 10)
  // 异常日志发送MQ超时时间
  lazy val exceptionSendTimeout = PropUtils.getInt(this.FIRE_ANALYSIS_LOG_EXCEPTION_SEND_TIMEOUT, 3000)
  // 异常发送的mq的集群url
  def exceptionTraceMQ: String = {
    val url = PropUtils.getString(this.FIRE_ANALYSIS_LOG_EXCEPTION_SEND_MQ_URL, "")
    FireKafkaConf.kafkaBrokers(url)
  }
  // 异常发送到mq的哪个topic
  def exceptionTraceMQTopic: String = PropUtils.getString(this.FIRE_ANALYSIS_LOG_EXCEPTION_SEND_MQ_TOPIC, "")
  // 根因发送的消息体阈值
  def exceptionTraceMQMessageMaxSize: Long = PropUtils.getLong(this.FIRE_ANALYSIS_LOG_EXCEPTION_SEND_MQ_MESSAGE_MAX_SIZE, 1048576)
  // 是否自动提交job
  lazy val jobAutoStart = PropUtils.getBoolean(this.FIRE_JOB_AUTO_START, true)
  lazy val accSyncMaxSize = PropUtils.getLong(this.FIRE_ACC_SYNC_MAX_SIZE, 100)
  // sql的set配置，如：this.spark.sql("set hive.exec.dynamic.partition=true")
  lazy val sqlConfMap = PropUtils.sliceKeys(this.FIRE_SQL_CONF_PREFIX) ++ PropUtils.sliceKeys(this.FIRE_SQL_CONF_PREFIX2) ++ PropUtils.sliceKeys(this.HIVE_CONF_PREFIX)
  // 获取命令行覆盖参数，优先级仅次于配置中心紧急参数
  lazy val cmdConfOverwriteMap = PropUtils.sliceKeys(this.CMD_CONF_OVERWRITE_PREFIX)

  /**
   * 获取配置的消费位点信息
   */
  def consumerInfo(keyNum: Int): String = PropUtils.getString(this.FIRE_CONSUMER_OFFSET_INFO, "", keyNum)

  /**
   * 是否将消费位点信息主动推送到指定的kafka topic中
   * @return
   */
  lazy val consumerOffsetExportEnable: Boolean = PropUtils.getBoolean(this.FIRE_CONSUMER_OFFSET_EXPORT_ENABLE, false)

  /**
   * 将offset消费信息发送到指定kafka
   */
  def consumerOffsetExportMqUrl: String = {
    val url = PropUtils.getString(this.FIRE_CONSUMER_OFFSET_EXPORT_MQ_URL, "")
    FireKafkaConf.kafkaBrokers(url)
  }

  /**
   * 将offset信息发送到指定的topic
   * @return
   */
  lazy val consumerOffsetExportMqTopic: String = PropUtils.getString(this.FIRE_CONSUMER_OFFSET_EXPORT_MQ_TOPIC, "")

  /**
   * 获取需要打印类加载路径信息的列表
   */
  lazy val codeResource: String = PropUtils.getString(this.FIRE_DEBUG_CLASS_CODE_RESOURCE, "")

  /**
   * 是否开启分布式执行，用于在各container端执行指定的代码逻辑
   */
  lazy val distributeExecuteEnable = PropUtils.getBoolean(this.FIRE_DISTRIBUTE_EXECUTE_ENABLE, true)

  /**
   * 分布式执行各引擎的类型
   */
  lazy val distributeExecuteClass = PropUtils.getString(this.FIRE_DISTRIBUTE_EXECUTE_CLASS, "")

  /**
   * 配置文件列表，可通过提交任务的命令行参数指定（多个文件以逗号分隔）：
   * 1. spark引擎：--conf fire.config.files='file:///tmp/a.properties,file:///tmp/b.properties'
   * 2. flink引擎：-D fire.config.files='file:///tmp/a.properties,file:///tmp/b.properties'
   */
  lazy val configFiles = PropUtils.getString(this.FILRE_CONFIG_FILES, "")

  /**
   * 获取容错级别：NONE/TASK/STAGE/JOB/Container/Master
   */
  def errorToleranceLevel: ErrorTolerance = {
    val level = PropUtils.getString(this.FIRE_ERROR_TOLERANCE_LEVEL, "NONE")
    ErrorTolerance.valueOf(level.toUpperCase)
  }

  /**
   * 容错阈值
   */
  lazy val errorToleranceThreshold: Long = PropUtils.getLong(this.FIRE_ERROR_TOLERANCE_THRESHOLD, 0)

  /**
   * 是否启用yarn container内存使用监控
   */
  lazy val containerMonitorEnable: Boolean = PropUtils.getBoolean(this.FIRE_CONTAINER_MONITOR_ENABLE, true)

  /**
   * 监控container容器内存使用的周期
   */
  lazy val containerMonitorInterval: Long = PropUtils.getLong(this.FIRE_CONTAINER_MONITOR_INTERVAL, 10 * 1000)

  /**
   * 监控container容器物理内存的上限比例
   */
  lazy val containerMonitorPmemRatio: Double = PropUtils.getDouble(this.FIRE_CONTAINER_MONITOR_PMEM_RATIO, 1.8)

  /**
   * 监控container容器虚拟内存的上限比例
   */
  lazy val containerMonitorVmemRatio: Double = PropUtils.getDouble(this.FIRE_CONTAINER_MONITOR_VMEM_RATIO, 2.0)

  /**
   * 生产环境私钥配置
   */
  lazy val encryptPrivateKeyProd: String = PropUtils.getString(this.FIRE_ENCRYPT_PRIVATE_KEY_PROD)

  /**
   * 测试环境私钥配置
   */
  lazy val encryptPrivateKeyTest: String = PropUtils.getString(this.FIRE_ENCRYPT_PRIVATE_KEY_TEST)

  /**
   * fire内置共享线程池大小
   */
  lazy val sharedThreadPoolSize: Int = math.max(math.abs(PropUtils.getInt(this.FIRE_SHARED_THREAD_POOL_MAX_SIZE, 5)), 1)

  /**
   * 是否启用Trace代码增强
   */
  def traceCodeTraceEnable: Boolean = PropUtils.getBoolean(this.FIRE_TRACE_CODE_TRACE_ENABLE, false)

  /**
   * Trace代码增强目标类与方法，格式：全限定类名.方法名，方法名为*表示全部方法
   */
  def traceCodeTraceClass: String = PropUtils.getString(this.FIRE_TRACE_CODE_TRACE_CLASS, "")

  /**
   * Trace代码增强打印日志的最小耗时阈值，单位 ms（与 REST 字段 thresholdMs 一致）
   */
  lazy val traceCodeTraceThresholdMs = math.abs(PropUtils.getLong(this.FIRE_TRACE_CODE_TRACE_THRESHOLD_MS, 10L))

  /**
   * 是否启用代码标准化分析
   */
  def traceCodeStandardEnable: Boolean = PropUtils.getBoolean(this.FIRE_TRACE_CODE_STANDARD_ENABLE, true)

  /**
   * 代码标准化分析的原生API与Fire封装API映射（Base64编码的JSON数组）
   */
  def traceCodeStandardApi: String = PropUtils.getString(this.FIRE_TRACE_CODE_STANDARD_API, "")

  /**
   * 代码标准化分析时长，单位分钟
   */
  lazy val traceCodeStandardDurationMin: Long = math.abs(PropUtils.getLong(this.FIRE_TRACE_CODE_STANDARD_DURATION_MIN, 10L))

  /**
   * 一旦扫描到不合法API调用是否直接退出分析
   */
  lazy val traceCodeStandardAutoExit: Boolean = PropUtils.getBoolean(this.FIRE_TRACE_CODE_STANDARD_AUTO_EXIT, true)

  /**
   * 代码标准化分析调用栈扫描深度
   */
  lazy val traceCodeStandardStackScanDepth: Int = math.max(math.abs(PropUtils.getInt(this.FIRE_TRACE_CODE_STANDARD_STACK_SCAN_DEPTH, 28)), 1)

  /**
   * 代码标准化检测结果分布式采集的初始延迟，单位秒
   */
  def traceCodeStandardRunInitialDelay: Int = PropUtils.getInt(this.FIRE_TRACE_CODE_STANDARD_RUN_INITIAL_DELAY, 30)

  /**
   * 代码标准化检测结果分布式采集的执行周期，单位秒
   */
  def traceCodeStandardRunPeriod: Int = PropUtils.getInt(this.FIRE_TRACE_CODE_STANDARD_RUN_PERIOD, 60)

  /**
   * 代码标准化检测结果分布式采集的最大执行次数
   */
  def traceCodeStandardRunCount: Int = PropUtils.getInt(this.FIRE_TRACE_CODE_STANDARD_RUN_COUNT, 10)

  /**
   * 代码标准化分析结果发送到指定的kafka集群
   */
  lazy val traceCodeStandardSendMqUrl = {
    val url = PropUtils.getString(this.FIRE_TRACE_CODE_STANDARD_SEND_MQ_URL, "")
    FireKafkaConf.kafkaBrokers(url)
  }

  /**
   * 代码标准化分析结果发送到指定的kafka topic
   */
  lazy val traceCodeStandardSendMqTopic = PropUtils.getString(this.FIRE_TRACE_CODE_STANDARD_SEND_MQ_TOPIC, "")

  /**
   * Trace启动器
   */
  lazy val traceLauncher = PropUtils.getString(this.FIRE_TRACE_LAUNCHER)

  /**
   * 是否启用线程诊断分析总开关（container 端周期性检测，覆盖 deadlock + hang）
   */
  def threadAnalysisEnable: Boolean = PropUtils.getBoolean(this.FIRE_THREAD_ANALYSIS_ENABLE, false)

  /**
   * 线程诊断分析检测周期（ms）
   */
  def threadAnalysisIntervalMs: Long = math.max(PropUtils.getLong(this.FIRE_THREAD_ANALYSIS_INTERVAL, 60000L), 1000L)

  /**
   * 是否启用 JVM 死锁检测
   */
  def threadAnalysisDeadlockEnable: Boolean = PropUtils.getBoolean(this.FIRE_THREAD_ANALYSIS_DEADLOCK_ENABLE, true)

  /**
   * 检测到死锁持续超过阈值后，是否退出 JVM（false 时仅告警）
   */
  def threadAnalysisDeadlockExitEnable: Boolean = PropUtils.getBoolean(this.FIRE_THREAD_ANALYSIS_DEADLOCK_EXIT_ENABLE, true)

  /**
   * 检测到死锁后持续多久（ms）触发 JVM 退出（仅当 deadlock.exit.enable=true 时生效）
   */
  def threadAnalysisDeadlockExitDelayMs: Long = PropUtils.getLong(this.FIRE_THREAD_ANALYSIS_DEADLOCK_EXIT_DELAY, 300000L)

  /**
   * 是否启用夯住线程检测（按线程名/状态/堆栈关键字匹配）
   */
  def threadAnalysisHangEnable: Boolean = PropUtils.getBoolean(this.FIRE_THREAD_ANALYSIS_HANG_ENABLE, true)

  /**
   * 夯住线程名称关键字，多个以分号分隔，线程名包含任一关键字即命中
   */
  def threadAnalysisHangNamePatterns: Array[String] = {
    val raw = PropUtils.getString(this.FIRE_THREAD_ANALYSIS_HANG_NAMES, "")
    if (StringUtils.isBlank(raw)) {
      Array.empty[String]
    } else {
      raw.split(";").map(_.trim).filter(StringUtils.isNotBlank)
    }
  }

  /**
   * 检测到夯住线程持续超过阈值后，是否退出 JVM（false 时仅告警）
   */
  def threadAnalysisHangExitEnable: Boolean = PropUtils.getBoolean(this.FIRE_THREAD_ANALYSIS_HANG_EXIT_ENABLE, true)

  /**
   * 夯住线程命中后持续多久（ms）触发 JVM 退出（仅当 hang.exit.enable=true 时生效）
   */
  def threadAnalysisHangExitDelayMs: Long = PropUtils.getLong(this.FIRE_THREAD_ANALYSIS_HANG_EXIT_DELAY, 300000L)

  /**
   * 夯住线程检测关注的线程状态，多个以逗号分隔，默认 BLOCKED
   */
  def threadAnalysisHangStates: java.util.Set[Thread.State] = {
    val raw = PropUtils.getString(this.FIRE_THREAD_ANALYSIS_HANG_STATES, "BLOCKED")
    val states = new java.util.HashSet[Thread.State]()
    if (StringUtils.isBlank(raw)) {
      states.add(Thread.State.BLOCKED)
      return states
    }

    raw.split(",").map(_.trim).filter(StringUtils.isNotBlank).foreach { name =>
      try {
        states.add(Thread.State.valueOf(name.toUpperCase))
      } catch {
        case _: IllegalArgumentException =>
      }
    }
    if (states.isEmpty) states.add(Thread.State.BLOCKED)
    states
  }

  /**
   * 夯住线程堆栈关键字，多个以分号分隔；配置后仅当堆栈包含任一关键字时才判定为夯住
   */
  def threadAnalysisHangStackKeywords: Array[String] = {
    val raw = PropUtils.getString(this.FIRE_THREAD_ANALYSIS_HANG_STACK_KEYWORDS, "")
    if (StringUtils.isBlank(raw)) {
      Array.empty[String]
    } else {
      raw.split(";").map(_.trim).filter(StringUtils.isNotBlank)
    }
  }
}