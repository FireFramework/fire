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

package com.zto.fire.flink.util

import com.fasterxml.jackson.databind.JsonNode
import com.fasterxml.jackson.databind.node.ObjectNode
import com.zto.fire.common.bean.rest.ResultMsg
import com.zto.fire.common.enu.ErrorCode
import com.zto.fire.common.util._
import org.apache.commons.lang3.StringUtils
import org.apache.flink.configuration.GlobalConfiguration

import scala.collection.mutable.ArrayBuffer

/**
 * JobManager rest接口工具类
 * <p>用于封装对flink的/jobs/:jobid/resource-requirements接口的读写，实现任务在运行时的资源调整（热重启）</p>
 *
 * @author zhanggougou
 * @since fire 3.0.2
 */
object JobMannagerRestUtil extends Serializable with Logging {
  // flink返回错误信息时，错误内容位于errors字段中
  private[this] val ERROR_FIELD = "errors"

  /**
   * 查询当前任务的资源要求
   * <p>不返回flink的原始资源要求，仅返回所有算子并行度上限（upperBound）中的最大值，
   * 调用端据此即可知道当前任务可调整到的最大并行度</p>
   *
   * @return 成功时返回裸数字（所有算子中最大的并行度上限），失败时返回ResultMsg的错误信息
   */
  def resourceRequirements(): AnyRef = {
    this.resourceRequirementsUrl match {
      case Some(url) => {
        try {
          val response = HttpClientUtils.doGet(url)
          logInfo(s"[resourceRequirements] 请求地址：$url，响应长度：${if (response == null) 0 else response.length}")
          logInfo(s"[resourceRequirements] 响应内容：$response")
          if (this.isErrorResponse(response)) {
            ResultMsg.buildError(response, ErrorCode.ERROR)
          } else {
            this.maxUpperBound(response) match {
              case Some(maxUpperBound) => ResultMsg.buildSuccess(Integer.valueOf(maxUpperBound), ErrorCode.SUCCESS.toString)
              case None => ResultMsg.buildError(s"未获取到算子的并行度上限，请确认任务已开启自适应调度，响应：$response", ErrorCode.ERROR)
            }
          }
        } catch {
          case e: Exception => {
            logError(s"[resourceRequirements] 获取资源要求失败，请求地址：$url", e)
            ResultMsg.buildError(s"获取资源要求失败：${e.getMessage}", ErrorCode.ERROR)
          }
        }
      }
      case None => ResultMsg.buildError("未获取到jm的rest地址或当前任务的jobId", ErrorCode.ERROR)
    }
  }

  /**
   * 热重启：动态调整当前任务的并行度
   * <p>先读取任务当前的资源要求，将可调整算子的并行度上下限改写为目标值后再提交给flink，
   * 由flink的adaptive调度器在运行时生效，无需重启任务</p>
   * <p>注意：并行度上下限均为1的算子（如Hive/文件sink的committer）会保持不动，
   * 因为这类算子通常强依赖单并行度语义，强制扩大并行度会破坏其正确性
   * （如文件sink的提交算子rescale后无法正确恢复，可能导致恢复失败或脏文件）</p>
   *
   * @param parallelism 目标并行度
   * @return 接口调用结果
   */
  def hotRestart(parallelism: Integer): AnyRef = {
    if (parallelism == null) return ResultMsg.buildError("parallelism不能为空", ErrorCode.PARAM_ILLEGAL)
    val target = parallelism.intValue()
    if (target <= 0) return ResultMsg.buildError("parallelism必须大于0", ErrorCode.PARAM_ILLEGAL)

    this.resourceRequirementsUrl match {
      case Some(url) => {
        try {
          val mapper = JSONUtils.newObjectMapperWithDefaultConf
          val response = HttpClientUtils.doGet(url)
          if (this.isErrorResponse(response)) {
            return ResultMsg.buildError(s"未获取到任务的资源要求，请确认任务已开启自适应调度，响应：$response", ErrorCode.ERROR)
          }

          val root = mapper.readTree(response)
          if (root == null || !root.isObject || root.size() == 0) {
            return ResultMsg.buildError(s"未获取到任务的资源要求，请确认任务已开启自适应调度，响应：$response", ErrorCode.ERROR)
          }

          // 热重启前检测YARN队列资源是否充足，不足则拒绝重启，避免因申请不到TaskManager而导致任务失败
          if (FlinkUtils.isYarnApplicationMode) {
            val currentParallelism = this.maxUpperBound(response).getOrElse(0)
            YarnQueueResourceChecker.checkQueueResources(currentParallelism, target) match {
              case Some(errMsg) => return ResultMsg.buildError(errMsg, ErrorCode.ERROR)
              case None => logInfo(s"[hotRestart] YARN队列资源充足，允许从并行度${currentParallelism}调整到$target")
            }
          }

          // 将可调整算子的并行度上下限统一改写为目标值
          // 并行度上下限均为1的算子（如Hive/文件sink的committer）必须保持不动，否则会破坏其单并行度语义
          val pinnedVertices = this.applyTargetParallelism(root, target)
          if (pinnedVertices.nonEmpty) logInfo(s"[hotRestart] 以下算子并行度上下限均为1，保持不动：${pinnedVertices.mkString(",")}")

          val resourceRequirements = mapper.writeValueAsString(root)
          logInfo(s"[hotRestart] 提交的资源要求：$resourceRequirements")
          HttpClientUtils.doPut(url, resourceRequirements)

          // doPut对非200的响应直接返回空串且丢弃响应体，无法区分成功与失败，故此处再查询一次：既能校验是否真正生效，也能拿到flink返回的真实错误信息
          val applied = HttpClientUtils.doGet(url)
          logInfo(s"[hotRestart] 调整后的资源要求：$applied")
          if (this.isErrorResponse(applied)) {
            ResultMsg.buildError(s"热重启失败，响应：$applied", ErrorCode.ERROR)
          } else if (!this.isParallelismApplied(applied, target)) {
            ResultMsg.buildError(s"热重启未生效，请联系平台管理人员，期望并行度：$target，当前资源要求：$applied", ErrorCode.ERROR)
          } else {
            val pinnedHint = if (pinnedVertices.nonEmpty) s"，其中${pinnedVertices.size}个并行度上下限均为1的算子保持不动" else ""
            ResultMsg.buildSuccess(s"热重启成功，jobId=${FlinkUtils.getJobId}，可调整算子的并行度已调整为$target$pinnedHint", ErrorCode.SUCCESS.toString)
          }
        } catch {
          case e: Exception => {
            logError("[hotRestart] 热重启失败", e)
            ResultMsg.buildError(s"热重启失败：${e.getMessage}", ErrorCode.ERROR)
          }
        }
      }
      case None => ResultMsg.buildError("未获取到jm的rest地址或当前任务的jobId", ErrorCode.ERROR)
    }
  }

  /**
   * 将资源要求中可调整算子的并行度上下限改写为目标值
   * <p>并行度上下限均为1的算子（如Hive/文件sink的committer）保持不动，直接跳过，
   * 避免破坏其强依赖单并行度的语义（如文件sink的提交算子rescale后无法正确恢复）</p>
   *
   * @param root   resource-requirements接口返回的资源要求（会被原地修改）
   * @param target 目标并行度
   * @return 被跳过的算子key列表（并行度上下限均为1）
   */
  private[this] def applyTargetParallelism(root: JsonNode, target: Int): ArrayBuffer[String] = {
    val pinnedVertices = ArrayBuffer.empty[String]
    val vertices = root.fields()
    while (vertices.hasNext) {
      val entry = vertices.next()
      val vertex = entry.getValue
      if (vertex.isObject) {
        val vertexNode = vertex.asInstanceOf[ObjectNode]
        val parallelismNode =
          if (vertexNode.has("parallelism") && vertexNode.get("parallelism").isObject) vertexNode.get("parallelism").asInstanceOf[ObjectNode]
          else vertexNode.putObject("parallelism")
        val lowerBound = parallelismNode.path("lowerBound").asInt(0)
        val upperBound = parallelismNode.path("upperBound").asInt(0)
        if (lowerBound == 1 && upperBound == 1) {
          // 上下限均为1，保持不动
          pinnedVertices += entry.getKey
        } else {
          parallelismNode.put("lowerBound", target)
          parallelismNode.put("upperBound", target)
        }
      }
    }
    pinnedVertices
  }

  /**
   * 判断响应体是否为flink返回的错误信息
   *
   * @param response 响应体
   * @return true：错误响应
   */
  private[this] def isErrorResponse(response: String): Boolean = {
    if (StringUtils.isBlank(response)) return false
    try {
      val root = JSONUtils.newObjectMapperWithDefaultConf.readTree(response)
      root != null && root.has(ERROR_FIELD)
    } catch {
      case _: Exception => false
    }
  }

  /**
   * 校验资源要求中所有可调整算子的并行度是否均已调整为期望值
   * <p>并行度上下限均为1的算子（如Hive/文件sink的committer）本就保持不动，视为已生效</p>
   *
   * @param response 查询到的资源要求
   * @param target   期望的并行度
   * @return true：全部已生效
   */
  private[this] def isParallelismApplied(response: String, target: Int): Boolean = {
    val root = JSONUtils.newObjectMapperWithDefaultConf.readTree(response)
    if (root == null || !root.isObject || root.size() == 0) return false

    val notApplied = ArrayBuffer.empty[String]
    val vertices = root.fields()
    while (vertices.hasNext) {
      val entry = vertices.next()
      val parallelism: JsonNode = entry.getValue.path("parallelism")
      if (parallelism.isMissingNode) {
        notApplied += entry.getKey
      } else {
        val lowerBound = parallelism.path("lowerBound").asInt(-1)
        val upperBound = parallelism.path("upperBound").asInt(-1)
        // 上下限均为1的算子保持不动，视为已生效；其余算子需等于目标值
        val applied = (lowerBound == 1 && upperBound == 1) || (lowerBound == target && upperBound == target)
        if (!applied) notApplied += entry.getKey
      }
    }

    if (notApplied.nonEmpty) logWarning(s"[hotRestart] 以下算子的并行度未生效：${notApplied.mkString(",")}")
    notApplied.isEmpty
  }

  /**
   * 获取所有算子并行度上限（upperBound）中的最大值
   *
   * @param response resource-requirements接口返回的资源要求
   * @return 最大值，无有效值时返回None
   */
  private[this] def maxUpperBound(response: String): Option[Int] = {
    if (StringUtils.isBlank(response)) return None
    val root = JSONUtils.newObjectMapperWithDefaultConf.readTree(response)
    if (root == null || !root.isObject || root.size() == 0) return None

    var maxUpperBound: Option[Int] = None
    val vertices = root.fields()
    while (vertices.hasNext) {
      val parallelism: JsonNode = vertices.next().getValue.path("parallelism")
      if (parallelism.isObject && parallelism.has("upperBound")) {
        val upperBound = parallelism.get("upperBound").asInt(0)
        if (upperBound > 0 && (maxUpperBound.isEmpty || upperBound > maxUpperBound.get)) {
          maxUpperBound = Some(upperBound)
        }
      }
    }

    logInfo(s"[resourceRequirements] 所有算子并行度上限的最大值：${maxUpperBound.getOrElse("无")}")
    maxUpperBound
  }

  /**
   * 构建当前任务的resource-requirements接口地址
   * <p>jobId从当前任务env所持有的configuration中读取，不做合法性校验，
   * 非法值由flink的rest接口返回错误</p>
   *
   * @return 接口地址，获取不到时返回None
   */
  private[this] def resourceRequirementsUrl: Option[String] = {
    val jmRestUrl = GlobalConfiguration.getJmRestUrl
    val jobId = FlinkUtils.getJobId
    if (StringUtils.isBlank(jmRestUrl)) {
      logWarning("[hotRestart] 未获取到jm的rest地址")
      None
    } else if (StringUtils.isBlank(jobId)) {
      logWarning("[hotRestart] 未获取到当前任务的jobId")
      None
    } else {
      Some(s"${StringUtils.removeEnd(jmRestUrl, "/")}/jobs/$jobId/resource-requirements")
    }
  }
}
