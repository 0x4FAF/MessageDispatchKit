using System.Diagnostics.CodeAnalysis;
using System.Runtime.CompilerServices;

namespace MessageDispatching;

/// <summary>
/// Nonblocking FIFO for one serialized producer and one serialized consumer.
/// Changing owners on either side requires a synchronized handoff.
/// </summary>
internal sealed class SpscRingBuffer<T>
{
    private readonly T[] _slots;

    // Each side owns its cursor and a conservative snapshot of the opposite
    // cursor. Refresh only when the snapshot would stop progress.
    private int _write;
    private int _cachedRead;
    private int _read;
    private int _cachedWrite;

    internal SpscRingBuffer(int capacity)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(capacity);
        ArgumentOutOfRangeException.ThrowIfGreaterThanOrEqual(capacity, Array.MaxLength);
        // One spare slot distinguishes full from empty for any capacity.
        _slots = new T[capacity + 1];
    }

    internal bool TryEnqueue(T item)
    {
        int write = _write;
        int next = Advance(write);
        if (next == _cachedRead)
        {
            _cachedRead = Volatile.Read(ref _read);
            if (next == _cachedRead)
                return false;
        }

        _slots[write] = item;
        Volatile.Write(ref _write, next); // Publish the initialized item.
        return true;
    }

    internal bool TryDequeue([MaybeNullWhen(false)] out T item)
    {
        int read = _read;
        if (read == _cachedWrite)
        {
            _cachedWrite = Volatile.Read(ref _write);
            if (read == _cachedWrite)
            {
                item = default;
                return false;
            }
        }

        item = _slots[read];
        if (RuntimeHelpers.IsReferenceOrContainsReferences<T>())
            _slots[read] = default!;

        Volatile.Write(ref _read, Advance(read)); // Release only after copying and clearing.
        return true;
    }

    private int Advance(int index) => index + 1 == _slots.Length ? 0 : index + 1;
}
