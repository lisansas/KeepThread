package com.github.yournamehere

import android.content.Context
import android.os.Handler
import android.os.Looper
import android.os.SystemClock
import com.aliucord.annotations.AliucordPlugin
import com.aliucord.entities.Plugin
import com.aliucord.utils.RxUtils
import com.aliucord.utils.RxUtils.subscribe
import com.aliucord.wrappers.ChannelWrapper.Companion.guildId
import com.aliucord.wrappers.ChannelWrapper.Companion.id
import com.aliucord.wrappers.ChannelWrapper.Companion.type
import com.discord.api.channel.Channel
import com.discord.stores.StoreStream
import com.discord.utilities.channel.ChannelSelector
import com.discord.utilities.rest.RestAPI
import com.discord.utilities.rx.ObservableExtensionsKt
import rx.Subscription

@AliucordPlugin(requiresRestart = true)
@Suppress("unused")
class KeepThread : Plugin() {
    private class Restore(val guildId: Long, val threadId: Long, val deadline: Long) {
        var attempts = 0
    }

    private val handler = Handler(Looper.getMainLooper())
    private val visited = HashSet<Long>() // servers seen since the app started
    private var pending: Restore? = null
    private var current: Channel? = null
    private var subscription: Subscription? = null
    private val restoreTask = Runnable { restore() }

    override fun start(context: Context) {
        subscription = StoreStream.getChannelsSelected().observeSelectedChannel().subscribe {
            val channel: Channel? = this
            if (channel != null) handler.post { onSelected(channel) }
        }
    }

    override fun stop(context: Context) {
        subscription?.unsubscribe()
        handler.removeCallbacksAndMessages(null)
        pending = null
    }

    private fun isThread(channel: Channel) = channel.type in 10..12

    private fun onSelected(channel: Channel) {
        current = channel
        val guildId = channel.guildId
        if (guildId == 0L || channel.id == 0L) return // DMs or still loading

        val key = "thread_$guildId"
        val now = SystemClock.elapsedRealtime()

        // First visit since app start: the stored value is from the previous session
        if (visited.add(guildId)) {
            val saved = settings.getLong(key, 0L)
            if (saved != 0L) pending = Restore(guildId, saved, now + 10_000)
        }

        val target = pending
        if (target != null && target.guildId == guildId && now < target.deadline) {
            if (!isThread(channel)) {
                // The app fell back to another channel, so jump back shortly
                handler.removeCallbacks(restoreTask)
                handler.postDelayed(restoreTask, 1_500)
                return
            }
            if (channel.id == target.threadId) return // keep watching for a late fallback
            pending = null // a different thread was opened on purpose
        }

        if (isThread(channel)) settings.setLong(key, channel.id) else settings.remove(key)
    }

    // Still in the same server and not inside a thread
    private fun stillNeeded(target: Restore): Boolean {
        val channel = current ?: return false
        return pending === target && channel.guildId == target.guildId && !isThread(channel)
    }

    private fun restore() {
        val target = pending ?: return
        if (!stillNeeded(target)) return
        if (target.attempts >= 2) {
            pending = null
            return
        }
        target.attempts++

        val cached = StoreStream.getChannels().findChannelById(target.threadId)
        if (cached != null) {
            select(target, cached)
            return
        }

        // Thread not loaded yet: fetch it and add it to the store first
        val request = RestAPI.Companion!!.api.getChannel(target.threadId)
        ObservableExtensionsKt.computationBuffered(request)!!.subscribe(
            RxUtils.createActionSubscriber<Channel>(
                onNext = { channel ->
                    val selector = ChannelSelector.getInstance()
                    selector.dispatcher.schedule {
                        selector.stream.handleThreadCreateOrUpdate(channel)
                        handler.postDelayed({ select(target, channel) }, 300)
                    }
                },
                onError = { logger.error(it) },
            ),
        )
    }

    private fun select(target: Restore, thread: Channel) {
        if (stillNeeded(target)) ChannelSelector.getInstance().selectChannel(thread, null, null)
    }
}
