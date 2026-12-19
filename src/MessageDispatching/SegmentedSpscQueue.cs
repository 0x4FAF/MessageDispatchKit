using System.Diagnostics.CodeAnalysis;

namespace MessageDispatching;

/// <summary>
/// Unbounded FIFO. One serialized producer and one serialized consumer, with
/// synchronized handoff on either side. Sustained overload can exhaust memory.
/// </summary>
internal sealed class SegmentedSpscQueue<T>
{
    private sealed class Segment(int capacity)
    {
        internal readonly SpscRingBuffer<T> Ring = new(capacity);
        internal Segment? Next;
    }

    private readonly int _capacity;
    private Segment _head; // Consumer only
    private Segment _tail; // Producer only

    internal SegmentedSpscQueue(int segmentCapacity)
    {
        _capacity = segmentCapacity;
        _head = _tail = new Segment(segmentCapacity);
    }

    internal void Enqueue(T item)
    {
        var tail = _tail;
        if (tail.Ring.TryEnqueue(item))
            return;

        // Never resume writing this ring, even if the reader frees space.
        var next = new Segment(_capacity);
        if (!next.Ring.TryEnqueue(item))
            throw new InvalidOperationException("Fresh segment rejected its first item.");
        Volatile.Write(ref tail.Next, next);
        _tail = next;
    }

    internal bool TryDequeue([MaybeNullWhen(false)] out T item)
    {
        var head = _head;
        if (head.Ring.TryDequeue(out item))
            return true;

        var next = Volatile.Read(ref head.Next);
        if (next is null)
            return false;

        // The writer might have filled the empty ring and rolled over between
        // our two reads. After acquiring Next the old ring is sealed.
        if (head.Ring.TryDequeue(out item))
            return true;

        _head = next; // Forward links only. The old segment can now be collected.
        return next.Ring.TryDequeue(out item);
    }
}
