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
 *  Unless required by applicable law or agreed to in writing, software
 *  distributed under the License is distributed on an "AS IS" BASIS,
 *  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 *  See the License for the specific language governing permissions and
 *  limitations under the License.
 */

package com.zto.fire.flink.util

import com.fasterxml.jackson.databind.JsonNode
import com.zto.fire.common.util._
import org.apache.commons.lang3.StringUtils

import scala.collection.mutable.ListBuffer

/**
 * YARN队列资源检测工具类
 * <p>在热重启前调用，通过YARN ResourceManager的REST接口查询本任务所在队列的剩余资源，
 * 判断提升并行度所需的额外内存/CPU是否充足，不足则拒绝热重启，避免因申请不到TaskManager而导致任务失败</p>
 *
 * @author zhanggougou
 * @since fire 3.0.2
 */
object YarnQueueResourceChecker extends Serializable with Logging {
  // RM webapp默认端口
  private[this] val RM_WEBAPP_DEFAULT_PORT = "8088"

  /**
   * 检测YARN队列资源是否足以支持把并行度从currentParallelism调整到targetParallelism
   * <p>仅在targetParallelism大于currentParallelism（即需要申请额外资源）时才校验；
   * 任一资源维度（内存/CPU）不足即返回错误信息</p>
   *
   * @param currentParallelism 当前并行度（所有算子并行度上限的最大值）
   * @param targetParallelism  目标并行度
   * @return None：资源充足，允许热重启；Some(msg)：资源不足或无法检测，msg为拒绝原因
   */
  def checkQueueResources(currentParallelism: Int, targetParallelism: Int): Option[String] = {
    // 不增加并行度（缩容或不变）不会申请额外资源，无需校验
    if (targetParallelism <= currentParallelism) return None

    val appId = FlinkUtils.getApplicationId
    if (StringUtils.isBlank(appId)) {
      return Some("未获取到YARN的applicationId，无法检测队列资源，已拒绝热重启")
    }

    val rmAddrs = this.rmWebappAddresses
    if (rmAddrs.isEmpty) {
      return Some("未获取到YARN ResourceManager地址，无法检测队列资源，已拒绝热重启")
    }
    logInfo(s"[hotRestart] 探测到YARN ResourceManager地址：${rmAddrs.mkString(",")}")

    // 1. 集群总资源（内存MB、CPU核）
    val clusterMetrics = this.firstJson(rmAddrs, "/ws/v1/cluster/metrics").flatMap(node => Option(node.get("clusterMetrics")))
    val totalMB = clusterMetrics.map(_.path("totalMB").asLong(-1L)).getOrElse(-1L)
    val totalVCores = clusterMetrics.map(_.path("totalVirtualCores").asLong(-1L)).getOrElse(-1L)
    if (clusterMetrics.isEmpty || totalMB <= 0) {
      return Some("无法获取YARN集群资源指标，已拒绝热重启")
    }

    // 2. 本任务所在队列
    val queueName = this.queryAppQueue(rmAddrs, appId)
    if (queueName.isEmpty) {
      return Some(s"无法获取任务所在YARN队列（appId=$appId），已拒绝热重启")
    }

    // 3. 队列剩余资源
    val schedulerInfo = this.firstJson(rmAddrs, "/ws/v1/cluster/scheduler")
      .flatMap(node => Option(node.get("scheduler")).flatMap(sch => Option(sch.get("schedulerInfo"))))
    if (schedulerInfo.isEmpty) {
      return Some("无法获取YARN调度器队列信息，已拒绝热重启")
    }

    val available = this.queueAvailableResources(schedulerInfo.get, queueName.get, totalMB, totalVCores)
    if (available.isEmpty) {
      return Some(s"未在YARN调度器中找到队列：${queueName.get}，已拒绝热重启")
    }
    val (availableMB, availableVCores) = available.get

    // 4. 计算目标并行度所需的额外资源
    val slotsPerTM = math.max(1, PropUtils.getInt("taskmanager.numberOfTaskSlots", 1))
    val tmMemoryMB = this.parseMemoryToMb(PropUtils.getString("taskmanager.memory.process.size", ""))
    if (tmMemoryMB <= 0) {
      return Some("无法获取taskmanager.memory.process.size配置，无法计算所需内存，已拒绝热重启")
    }
    val tmCores = math.max(0.01, PropUtils.getDouble("taskmanager.cpu.cores", 1.0))

    val currentTMs = math.ceil(currentParallelism.toDouble / slotsPerTM).toLong
    val targetTMs = math.ceil(targetParallelism.toDouble / slotsPerTM).toLong
    val extraTMs = math.max(0L, targetTMs - currentTMs)
    val needMB = extraTMs * tmMemoryMB
    val needCores = (extraTMs * tmCores * 1000).toLong / 1000.0

    logInfo(s"[hotRestart] 队列${queueName.get}可用内存=${availableMB}MB/可用核=${availableVCores}，从并行度${currentParallelism}调整到${targetParallelism}需额外TM=${extraTMs}（内存${needMB}MB/核${needCores}）")

    if (needMB > availableMB) {
      Some(s"YARN队列资源不足：需额外内存${needMB}MB，队列当前可用${availableMB}MB，已拒绝热重启")
    } else if (needCores > availableVCores) {
      Some(s"YARN队列资源不足：需额外CPU核$needCores，队列当前可用${availableVCores}，已拒绝热重启")
    } else {
      None
    }
  }

  /**
   * 自动探测YARN ResourceManager的webapp地址（host:port）
   * <p>优先级：fire/yarn配置项显式指定 > 反射读取JM进程内的Hadoop YarnConfiguration（含HA）</p>
   */
  private[this] def rmWebappAddresses: List[String] = {
    val addrs = ListBuffer.empty[String]

    // 1. 配置项兜底（用户可显式指定，绕过自动探测）
    Seq(
      PropUtils.getString("fire.yarn.resourcemanager.webapp.address", ""),
      PropUtils.getString("yarn.resourcemanager.webapp.address", "")
    ).foreach(v => this.normalizeRmWebapp(v).foreach(addrs += _))

    // 2. 反射读取JM进程内的Hadoop YarnConfiguration（hadoop依赖为provided，运行时在classpath上）
    try {
      val yarnConfClass = Class.forName("org.apache.hadoop.yarn.conf.YarnConfiguration")
      val yarnConf = yarnConfClass.newInstance()
      val get = yarnConfClass.getMethod("get", classOf[String])

      def conf(key: String): String = {
        val v = get.invoke(yarnConf, key)
        if (v == null) "" else v.toString
      }

      // 非HA：yarn.resourcemanager.webapp.address
      this.normalizeRmWebapp(conf("yarn.resourcemanager.webapp.address")).foreach(addrs += _)

      // HA：yarn.resourcemanager.ha.rm-ids 逗号分隔，再取各自 yarn.resourcemanager.webapp.address.<id>
      val rmIds = conf("yarn.resourcemanager.ha.rm-ids")
      if (StringUtils.isNotBlank(rmIds)) {
        rmIds.split(",").map(_.trim).filter(_.nonEmpty).foreach { id =>
          this.normalizeRmWebapp(conf(s"yarn.resourcemanager.webapp.address.$id")).foreach(addrs += _)
        }
      }

      // 兜底：yarn.resourcemanager.hostname + 默认8088端口（0.0.0.0 由 normalizeRmWebapp 过滤）
      val host = conf("yarn.resourcemanager.hostname")
      if (StringUtils.isNotBlank(host)) {
        this.normalizeRmWebapp(host.trim).foreach(addrs += _)
      }
    } catch {
      case e: Exception => logWarning("[hotRestart] 反射读取Hadoop YarnConfiguration失败，无法自动探测RM地址", e)
    }

    addrs.toList.distinct
  }

  /**
   * 规范化RM webapp地址：去协议头、补默认端口
   */
  private[this] def normalizeRmWebapp(address: String): Option[String] = {
    if (StringUtils.isBlank(address)) return None
    var addr = address.trim
    if (addr.startsWith("http://")) addr = addr.substring("http://".length)
    else if (addr.startsWith("https://")) addr = addr.substring("https://".length)
    addr = StringUtils.removeEnd(addr, "/")
    if (addr.isEmpty) return None

    val colon = addr.lastIndexOf(':')
    if (colon < 0) addr = s"$addr:$RM_WEBAPP_DEFAULT_PORT"
    else if (colon == addr.length - 1) addr = s"$addr$RM_WEBAPP_DEFAULT_PORT"

    // 过滤通配/未指定地址：0.0.0.0、:: 这类是绑定地址而非可连接的RM地址
    val host = addr.substring(0, addr.lastIndexOf(':'))
    if (host == "0.0.0.0" || host == "::" || host == ":" || host.isEmpty) None
    else Some(addr)
  }

  /**
   * 依次尝试多个RM地址，返回第一个有效（非RemoteException）的JSON响应
   */
  private[this] def firstJson(rmAddrs: List[String], path: String): Option[JsonNode] = {
    var result: Option[JsonNode] = None
    val it = rmAddrs.iterator
    while (it.hasNext && result.isEmpty) {
      result = this.queryJson(it.next(), path)
    }
    result
  }

  /**
   * 请求单个RM地址并解析JSON，异常或无响应返回None
   */
  private[this] def queryJson(base: String, path: String): Option[JsonNode] = {
    val url = s"http://${StringUtils.removeEnd(base, "/")}$path"
    try {
      val body = HttpClientUtils.doGetIgnore(url)
      if (StringUtils.isBlank(body)) {
        logWarning(s"[hotRestart] 请求YARN RM无响应：$url")
        return None
      }
      val node = JSONUtils.newObjectMapperWithDefaultConf.readTree(body)
      if (node == null || node.has("RemoteException")) {
        logWarning(s"[hotRestart] YARN RM返回异常：$url => $body")
        None
      } else {
        Some(node)
      }
    } catch {
      case e: Exception =>
        logWarning(s"[hotRestart] 请求YARN RM失败：$url", e)
        None
    }
  }

  /**
   * 查询本任务所在YARN队列
   */
  private[this] def queryAppQueue(rmAddrs: List[String], appId: String): Option[String] = {
    this.firstJson(rmAddrs, s"/ws/v1/cluster/apps/$appId") match {
      case Some(node) =>
        val queue = node.path("app").path("queue").asText("")
        if (StringUtils.isBlank(queue)) {
          logWarning(s"[hotRestart] 获取任务队列为空，appId=$appId，响应：$node")
          None
        } else {
          logInfo(s"[hotRestart] 任务所在YARN队列：$queue")
          Some(queue)
        }
      case None => None
    }
  }

  /**
   * 从调度器信息中解析队列剩余资源（内存MB、CPU核）
   *
   * @param schedulerInfo /ws/v1/cluster/scheduler 返回的 schedulerInfo 节点
   * @param queueName     队列名（可能为全路径，如 root.default）
   * @param totalMB       集群内存总量
   * @param totalVCores   集群CPU核总量
   * @return Some((可用内存MB, 可用CPU核))，找不到队列或无法解析返回None
   */
  private[this] def queueAvailableResources(schedulerInfo: JsonNode, queueName: String, totalMB: Long, totalVCores: Long): Option[(Long, Long)] = {
    val schedulerType = schedulerInfo.path("type").asText("")
    logInfo(s"[hotRestart] YARN调度器类型：$schedulerType")

    if ("capacityScheduler".equals(schedulerType)) {
      this.findCapacityQueue(schedulerInfo, queueName).flatMap { q =>
        val absMax = q.path("absoluteMaxCapacity").asDouble(-1.0)
        val absUsed = q.path("absoluteUsedCapacity").asDouble(-1.0)
        if (absMax < 0 || absUsed < 0) {
          logWarning(s"[hotRestart] 队列${queueName}缺少容量信息：$q")
          None
        } else {
          val availableMB = math.max(0L, ((absMax - absUsed) / 100.0 * totalMB).toLong)
          val availableVCores = math.max(0L, ((absMax - absUsed) / 100.0 * totalVCores).toLong)
          Some((availableMB, availableVCores))
        }
      }
    } else if ("fairScheduler".equals(schedulerType)) {
      this.findFairQueue(schedulerInfo, queueName).flatMap { q =>
        val usedMem = q.path("usedResources").path("memory").asLong(-1L)
        val usedCores = q.path("usedResources").path("vCores").asLong(-1L)
        if (usedMem < 0 || usedCores < 0) {
          logWarning(s"[hotRestart] 队列${queueName}缺少资源信息：$q")
          None
        } else {
          val maxMem = q.path("maxResources").path("memory").asLong(-1L)
          val maxCores = q.path("maxResources").path("vCores").asLong(-1L)
          // 未设置maxResources时视为不设上限，用集群总剩余兜底
          val availableMB = math.max(0L, if (maxMem > 0) maxMem - usedMem else totalMB - usedMem)
          val availableVCores = math.max(0L, if (maxCores > 0) maxCores - usedCores else totalVCores - usedCores)
          Some((availableMB, availableVCores))
        }
      }
    } else {
      logWarning(s"[hotRestart] 不支持的YARN调度器类型：$schedulerType")
      None
    }
  }

  /**
   * 在CapacityScheduler队列树中递归查找指定队列
   */
  private[this] def findCapacityQueue(node: JsonNode, queueName: String): Option[JsonNode] = {
    def matches(q: JsonNode): Boolean = this.queueMatches(q, queueName)

    def search(n: JsonNode): Option[JsonNode] = {
      val queuesNode = n.path("queues").path("queue")
      if (queuesNode.isArray) {
        val it = queuesNode.elements()
        while (it.hasNext) {
          val q = it.next()
          if (matches(q)) return Some(q)
          val sub = search(q)
          if (sub.isDefined) return sub
        }
        None
      } else if (queuesNode.isObject) {
        if (matches(queuesNode)) Some(queuesNode) else search(queuesNode)
      } else {
        None
      }
    }

    if (matches(node)) Some(node) else search(node)
  }

  /**
   * 在FairScheduler队列树中递归查找指定队列
   */
  private[this] def findFairQueue(node: JsonNode, queueName: String): Option[JsonNode] = {
    def matches(q: JsonNode): Boolean = this.queueMatches(q, queueName)

    def search(n: JsonNode): Option[JsonNode] = {
      // FairScheduler的childQueues是List<FairSchedulerQueueInfo>，JSON直接序列化为数组
      // （不似capacityScheduler用queues.queue包装）；兼容childQueues.queue这种包装形式
      val cq = n.path("childQueues")
      val children =
        if (cq.isMissingNode || cq.isNull) cq
        else {
          val wrapped = cq.path("queue")
          if (!wrapped.isMissingNode && (wrapped.isArray || wrapped.isObject)) wrapped
          else cq
        }
      if (children.isArray) {
        val it = children.elements()
        while (it.hasNext) {
          val q = it.next()
          if (matches(q)) return Some(q)
          val sub = search(q)
          if (sub.isDefined) return sub
        }
        None
      } else if (children.isObject) {
        if (matches(children)) Some(children) else search(children)
      } else {
        None
      }
    }

    val root = node.path("rootQueue")
    val rootNode = if (root.isObject) root else node
    if (matches(rootNode)) Some(rootNode) else search(rootNode)
  }

  /**
   * 判断队列节点是否匹配目标队列名（支持全路径匹配与末段匹配）
   */
  private[this] def queueMatches(q: JsonNode, queueName: String): Boolean = {
    val name = q.path("queueName").asText("")
    name.nonEmpty && (name == queueName || queueName.endsWith("." + name) || name == queueName.split("\\.").last)
  }

  /**
   * 将flink内存配置（如4096m/2g/1t）转换为MB
   *
   * @param value 内存配置值
   * @return MB数，无法解析返回-1
   */
  private[this] def parseMemoryToMb(value: String): Long = {
    if (StringUtils.isBlank(value)) return -1L
    val s = value.trim.toLowerCase

    val (numStr, unit) = {
      if (s.endsWith("tb")) (s.dropRight(2), "tb")
      else if (s.endsWith("gb")) (s.dropRight(2), "gb")
      else if (s.endsWith("mb")) (s.dropRight(2), "mb")
      else if (s.endsWith("kb")) (s.dropRight(2), "kb")
      else if (s.endsWith("t")) (s.dropRight(1), "t")
      else if (s.endsWith("g")) (s.dropRight(1), "g")
      else if (s.endsWith("m")) (s.dropRight(1), "m")
      else if (s.endsWith("k")) (s.dropRight(1), "k")
      else (s, "")
    }

    try {
      val num = numStr.trim.toDouble
      unit match {
        case "k" | "kb" => math.max(1L, (num / 1024).toLong)
        case "m" | "mb" => num.toLong
        case "g" | "gb" => (num * 1024).toLong
        case "t" | "tb" => (num * 1024 * 1024).toLong
        case _ => num.toLong // 无单位，按MB处理
      }
    } catch {
      case _: NumberFormatException => -1L
    }
  }
}
