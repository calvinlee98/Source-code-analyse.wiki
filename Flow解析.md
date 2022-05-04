Welcome to the Source-code-analyse wiki!
# 
# Flow：
 * 响应式流 和Rxjava很像  也有多种操作符
 * suspend fun 挂起函数 返回单个值；  flow 异步的Iterator
# Flow 基本原理
  ##   flow { } 返回一个SafeFlow（block : suspend FlowCollector<T>() -> Unit )
     用法：flow { emit(1) }.collect { println(it) }
     构造：public fun <T> flow(@BuilderInference block: suspend FlowCollector<T>.() -> Unit): Flow<T> = SafeFlow(block)
     flow { } 传入一个lambda 表达式  FlowCollector<T>.() -> Unit 其实是一个FlowCollector的扩展方法  () -> Unit
  
  ## collect
    public suspend fun Flow<*>.collect(): Unit = collect(NopCollector)
    public suspend inline fun <T> Flow<T>.collect(crossinline action: suspend (value: T) -> Unit): Unit =
             collect(object : FlowCollector<T> {
                override suspend fun emit(value: T) = action(value)
             })
    collect方法最终还是传入一个 FlowCollector<T> 对象

  ## SafeFlow collect方法的实现
  private class SafeFlow<T>(private val block: suspend FlowCollector<T>.() -> Unit) : AbstractFlow<T>() {
    override suspend fun collectSafely(collector: FlowCollector<T>) {
       /// block在构建SafeFlow的时候传入的lambda FlowCollector<T>( ) -> Unit
        collector.block()
    }
}

// collect 方法在父类 AbstractFlow 中
public abstract class AbstractFlow<T> : Flow<T>, CancellableFlow<T> {
    public final override suspend fun collect(collector: FlowCollector<T>) {
        val safeCollector = SafeCollector(collector, coroutineContext)
        try {
            collectSafely(safeCollector)
        } finally {
            safeCollector.releaseIntercepted()
        }
    }

    public abstract suspend fun collectSafely(collector: FlowCollector<T>)
}
 这也就解释了为什么flow{ } 创建一个冷流 collect -> AbstractFlow<T>.collect -> SafeFlow.collect -> SafeFlow.collectSafely -> SafeCollector.block()
这个block就是flow{ } 构建时传入的lambda SafeCollector<T>.() -> Unit 

 传入的object : SafeCollector 重写了 emit(T value) => action(value)  其实就调用了collect{ } 传入的lambda  suspend (value:T) -> Unit
# callbackFlow{ }
Creates an i_nstance of a coldFlow _with elements that are sent to a** SendChannel** provided to the builder's block of code via **ProducerScope**. It allows elements to be produced by code that is running in a different context or concurrently.

The resulting flow is cold, which means that **block is called every time** a terminal operator is applied to the resulting flow.

This builder ensures thread-safety and context preservation, thus the provided ProducerScope can be used from any context, e.g. from a callback-based API. The resulting flow completes as soon as the code in the block completes. **awaitClose should be used to keep the flow running**, otherwise the channel will be closed immediately when block completes. **awaitClose argument is called** either when **a flow consumer cancels the flow collection** or when a **callback-based API invokes SendChannel.close manually and is typically used to cleanup the resources after the completion**, e.g. unregister a callback. Using awaitClose **is mandatory** in order to prevent memory leaks when the flow collection is cancelled, otherwise the callback may keep running even when the flow collector is already completed. To avoid such leaks, this method throws IllegalStateException if block returns, but the channel is not closed yet.

A channel with the default buffer size is used. Use the buffer operator on the resulting flow to specify a user-defined value and to control what happens when data is produced faster than consumed, i.e. to control the back-pressure behavior.

Adjacent applications of callbackFlow, flowOn, buffer, and produceIn are always fused so that only one properly configured channel is used for execution.

Example of usage that converts a multi-shot callback API to a flow. For single-shot callbacks use suspendCancellableCoroutine.

fun flowFrom(api: CallbackBasedApi): Flow<T> = callbackFlow {
    val callback = object : Callback { // Implementation of some callback interface
        override fun onNextValue(value: T) {
            // To avoid blocking you can configure channel capacity using
            // either buffer(Channel.CONFLATED) or buffer(Channel.UNLIMITED) to avoid overfill
            trySendBlocking(value)
                .onFailure { throwable ->
                    // Downstream has been cancelled or failed, can log here
                }
        }
        override fun onApiError(cause: Throwable) {
            cancel(CancellationException("API Error", cause))
        }
        override fun onCompleted() = channel.close()
    }
    api.register(callback)
    /*
     * Suspends until either 'onCompleted'/'onApiError' from the callback is invoked
     * or flow collector is cancelled (e.g. by 'take(1)' or because a collector's coroutine was cancelled).
     * In both cases, callback will be properly unregistered.
     */
        awaitClose { api.unregister(callback) }
    }




  
