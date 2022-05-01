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
# SharedFlow



  
